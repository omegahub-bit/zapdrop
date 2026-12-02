import crypto from "crypto"

import Peer from "./peer.js";
import {randomizer} from "./helper.js";

const publicRoomRetentionMs = 3 * 60 * 1000;

export default class PairDropWsServer {

    constructor(conf) {
        this._conf = conf

        this._rooms = Object.create(null);
        this._roomSecrets = Object.create(null);
        this._keepAliveTimers = new Map();
        this._joinAttempts = new Map();
        this._publicRoomReservations = conf.publicRoomReservations || new Map();
    }

    connect(socket, request) {
        const peer = new Peer(socket, request, this._conf);
        this._onConnection(peer);
    }

    _onConnection(peer) {
        peer.socket.on('message', message => this._onMessage(peer, message));
        peer.socket.on('close', () => this._disconnect(peer));
        peer.socket.on('error', () => this._disconnect(peer));
        if (this._conf.heartbeat !== false) this._keepAlive(peer);

        this._send(peer, {
            type: 'ws-config',
            wsConfig: {
                rtcConfig: this._conf.rtcConfig,
                wsFallback: this._conf.wsFallback
            }
        });

        // send displayName
        this._send(peer, {
            type: 'display-name',
            displayName: peer.name.displayName,
            deviceName: peer.name.deviceName,
            peerId: peer.id,
            peerIdHash: peer.getPeerIdHash()
        });
    }

    _onMessage(sender, message) {
        if (sender.closed || (typeof message !== 'string' && !Buffer.isBuffer(message))) return;
        if (Buffer.byteLength(message) > (this._conf.wsFallback ? 512 : 24) * 1024) return;
        const now = Date.now();
        if (!sender.messageWindow || now - sender.messageWindow > 10000) {
            sender.messageWindow = now;
            sender.messageCount = 0;
        }
        const maxMessages = this._conf.wsFallback ? 2000 : 160;
        if (++sender.messageCount > maxMessages) {
            this._disconnect(sender);
            return;
        }

        try {
            message = JSON.parse(message);
        } catch (e) {
            console.warn("WS: Received JSON is malformed");
            return;
        }

        if (!message || typeof message !== 'object' || Array.isArray(message)) return;
        this._setKeepAliveTimerToNow(sender);

        switch (message.type) {
            case 'disconnect':
                this._onDisconnect(sender);
                break;
            case 'pong':
                this._setKeepAliveTimerToNow(sender);
                break;
            case 'join-ip-room':
                if (this._conf.discoverByIp !== false) this._joinIpRoom(sender);
                break;
            case 'join-stun-rooms':
                if (this._conf.discoverByIp !== false) this._onJoinStunRooms(sender, message);
                break;
            case 'room-secrets':
                this._onRoomSecrets(sender, message);
                break;
            case 'room-secrets-deleted':
                this._onRoomSecretsDeleted(sender, message);
                break;
            case 'pair-device-initiate':
                if (!this._joinRateLimited(sender)) this._onPairDeviceInitiate(sender);
                break;
            case 'pair-device-join':
                this._onPairDeviceJoin(sender, message);
                break;
            case 'pair-device-cancel':
                this._onPairDeviceCancel(sender);
                break;
            case 'regenerate-room-secret':
                this._onRegenerateRoomSecret(sender, message);
                break;
            case 'create-public-room':
                if (!this._joinRateLimited(sender)) this._onCreatePublicRoom(sender);
                break;
            case 'join-public-room':
                this._onJoinPublicRoom(sender, message);
                break;
            case 'leave-public-room':
                this._onLeavePublicRoom(sender);
                break;
            case 'signal':
                this._signalAndRelay(sender, message);
                break;
            case 'request':
            case 'header':
            case 'partition':
            case 'partition-received':
            case 'progress':
            case 'files-transfer-response':
            case 'file-transfer-complete':
            case 'message-transfer-complete':
            case 'text':
            case 'display-name-changed':
            case 'ws-chunk':
                // relay ws-fallback
                if (this._conf.wsFallback) {
                    this._signalAndRelay(sender, message);
                }

        }
    }

    _signalAndRelay(sender, message) {
        if (!['ip', 'secret', 'public-id'].includes(message.roomType)) return;
        if (typeof message.to !== 'string' || !Peer.isValidUuid(message.to)) return;
        let roomId;
        if (message.roomType === 'ip') {
            if (typeof message.roomId === 'string' && sender.discoveryRooms.includes(message.roomId) && this._rooms[message.roomId]?.[message.to]) {
                roomId = message.roomId;
            } else {
                roomId = sender.discoveryRooms.find(id => this._rooms[id]?.[sender.id] === sender && this._rooms[id]?.[message.to]) || sender.discoveryRoom;
            }
        } else {
            roomId = message.roomId;
        }
        if (typeof roomId !== 'string') return;
        if (message.roomType === 'secret' && !sender.roomSecrets.includes(roomId)) return;
        if (message.roomType === 'public-id' && sender.publicRoomId !== roomId) return;
        const room = this._rooms[roomId];
        if (!room || room[sender.id] !== sender) return;
        const recipient = room[message.to];
        if (!recipient || recipient === sender) return;

        if (message.type === 'signal' && !this._conf.wsFallback) {
            const sdp = message.sdp;
            const ice = message.ice;
            const validSdp = sdp && ['offer', 'answer'].includes(sdp.type) && typeof sdp.sdp === 'string';
            const validIce = ice && typeof ice.candidate === 'string';
            if (!validSdp && !validIce) return;
            this._send(recipient, {
                type: 'signal',
                ...(validSdp ? {sdp: {type: sdp.type, sdp: sdp.sdp}} : {
                    ice: {
                        candidate: ice.candidate,
                        sdpMid: typeof ice.sdpMid === 'string' ? ice.sdpMid : null,
                        sdpMLineIndex: Number.isInteger(ice.sdpMLineIndex) ? ice.sdpMLineIndex : null,
                        usernameFragment: typeof ice.usernameFragment === 'string' ? ice.usernameFragment : null
                    }
                }),
                sender: {id: sender.id, rtcSupported: sender.rtcSupported}
            });
            return;
        }

        delete message.to;
        message.sender = {id: sender.id, rtcSupported: sender.rtcSupported};
        this._send(recipient, message);
    }

    _joinRateLimited(peer) {
        const now = Date.now();
        let attempts = this._joinAttempts.get(peer.ip);
        if (!attempts || now >= attempts.until) {
            if (this._joinAttempts.size >= 2000) {
                for (const [key, window] of this._joinAttempts) {
                    if (now >= window.until) this._joinAttempts.delete(key);
                }
                if (this._joinAttempts.size >= 2000 && !this._joinAttempts.has(peer.ip)) return true;
            }
            attempts = {count: 0, until: now + 60000};
            this._joinAttempts.set(peer.ip, attempts);
        }
        if (++attempts.count <= 25) return false;
        this._send(peer, {type: 'join-key-rate-limit'});
        return true;
    }

    _onDisconnect(sender) {
        this._disconnect(sender);
    }

    _disconnect(sender) {
        if (sender.closed) return;
        sender.closed = true;
        this._removePairKey(sender.pairKey);
        sender.pairKey = null;

        this._cancelKeepAlive(sender);
        this._keepAliveTimers.delete(sender);

        this._leaveIpRoom(sender, true);
        this._leaveAllSecretRooms(sender, true);
        this._leavePublicRoom(sender, true);

        sender.socket.terminate();
    }

    _onRoomSecrets(sender, message) {
        if (!Array.isArray(message.roomSecrets)) return;
        const roomSecrets = message.roomSecrets.slice(0, 32).filter(secret =>
            typeof secret === 'string' && /^[\x20-\x7E]{64,256}$/.test(secret)
        );
        this._joinSecretRooms(sender, new Set(roomSecrets));
    }

    _onRoomSecretsDeleted(sender, message) {
        if (!Array.isArray(message.roomSecrets)) return;
        for (const secret of message.roomSecrets.slice(0, 32)) {
            if (sender.roomSecrets.includes(secret)) this._deleteSecretRoom(secret);
        }
    }

    _deleteSecretRoom(roomSecret) {
        const room = this._rooms[roomSecret];
        if (!room) return;

        for (const peerId in room) {
            const peer = room[peerId];

            this._leaveSecretRoom(peer, roomSecret, true);

            this._send(peer, {
                type: 'secret-room-deleted',
                roomSecret: roomSecret,
            });
        }
    }

    _onPairDeviceInitiate(sender) {
        let roomSecret = randomizer.getRandomString(256);
        let pairKey = this._createPairKey(sender, roomSecret);

        if (sender.pairKey) {
            this._removePairKey(sender.pairKey);
        }
        sender.pairKey = pairKey;

        this._send(sender, {
            type: 'pair-device-initiated',
            roomSecret: roomSecret,
            pairKey: pairKey
        });
        this._joinSecretRoom(sender, roomSecret);
    }

    _onPairDeviceJoin(sender, message) {
        if (this._joinRateLimited(sender)) return;

        if (typeof message.pairKey !== 'string' || !/^\d{6}$/.test(message.pairKey) ||
            !this._roomSecrets[message.pairKey] || sender.id === this._roomSecrets[message.pairKey].creator.id) {
            this._send(sender, { type: 'pair-device-join-key-invalid' });
            return;
        }

        const roomSecret = this._roomSecrets[message.pairKey].roomSecret;
        const creator = this._roomSecrets[message.pairKey].creator;
        this._removePairKey(message.pairKey);
        this._send(sender, {
            type: 'pair-device-joined',
            roomSecret: roomSecret,
            peerId: creator.id
        });
        this._send(creator, {
            type: 'pair-device-joined',
            roomSecret: roomSecret,
            peerId: sender.id
        });
        this._joinSecretRoom(sender, roomSecret);
        this._removePairKey(sender.pairKey);
    }

    _onPairDeviceCancel(sender) {
        const pairKey = sender.pairKey

        if (!pairKey) return;

        this._removePairKey(pairKey);
        this._send(sender, {
            type: 'pair-device-canceled',
            pairKey: pairKey,
        });
    }

    maintainPublicRoomReservations(now = Date.now()) {
        let hasReservations = false;
        for (const [roomId, expiresAt] of this._publicRoomReservations.entries()) {
            if (this._rooms[roomId]) {
                this._publicRoomReservations.set(roomId, now + publicRoomRetentionMs);
                hasReservations = true;
            } else if (expiresAt <= now) {
                this._publicRoomReservations.delete(roomId);
            } else {
                hasReservations = true;
            }
        }
        return hasReservations;
    }

    _onCreatePublicRoom(sender) {
        if (!this._conf.publicRoomReservations) this.maintainPublicRoomReservations();
        const now = Date.now();
        let publicRoomId;
        do {
            publicRoomId = randomizer.getRandomString(5, true).toLowerCase();
        } while (this._rooms[publicRoomId] || this._publicRoomReservations.get(publicRoomId) > now);

        this._send(sender, {
            type: 'public-room-created',
            roomId: publicRoomId
        });

        this._joinPublicRoom(sender, publicRoomId);
    }

    _onJoinPublicRoom(sender, message) {
        if (this._joinRateLimited(sender)) return;

        const roomId = message.publicRoomId;
        if (typeof roomId !== 'string' || !/^[a-z]{5}$/.test(roomId)) return;
        const room = this._rooms[roomId];
        const reserved = this._publicRoomReservations.get(roomId) > Date.now();
        if ((!room && !reserved) || (room && Object.keys(room).length >= 12 && !room[sender.id])) {
            this._send(sender, { type: 'public-room-id-invalid', publicRoomId: message.publicRoomId });
            return;
        }

        this._joinPublicRoom(sender, roomId);
    }

    _onLeavePublicRoom(sender) {
        this._leavePublicRoom(sender, true, false);
        this._send(sender, { type: 'public-room-left' });
    }

    _onRegenerateRoomSecret(sender, message) {
        const oldRoomSecret = message.roomSecret;
        if (typeof oldRoomSecret !== 'string' || !sender.roomSecrets.includes(oldRoomSecret)) return;
        const newRoomSecret = randomizer.getRandomString(256);

        // notify all other peers
        for (const peerId in this._rooms[oldRoomSecret]) {
            const peer = this._rooms[oldRoomSecret][peerId];
            this._send(peer, {
                type: 'room-secret-regenerated',
                oldRoomSecret: oldRoomSecret,
                newRoomSecret: newRoomSecret,
            });
            peer.removeRoomSecret(oldRoomSecret);
        }
        delete this._rooms[oldRoomSecret];
    }

    _createPairKey(creator, roomSecret) {
        let pairKey;
        do {
            // get randomInt until keyRoom not occupied
            pairKey = crypto.randomInt(1000000, 1999999).toString().substring(1); // include numbers with leading 0s
        } while (pairKey in this._roomSecrets)

        this._roomSecrets[pairKey] = {
            roomSecret: roomSecret,
            creator: creator
        }

        return pairKey;
    }

    _removePairKey(pairKey) {
        if (pairKey in this._roomSecrets) {
            this._roomSecrets[pairKey].creator.pairKey = null
            delete this._roomSecrets[pairKey];
        }
    }

    _joinIpRoom(peer) {
        if (peer.discoveryRoom) {
            this._joinRoom(peer, 'ip', peer.discoveryRoom);
            const roomSize = Object.keys(this._rooms[peer.discoveryRoom] || {}).length;
            console.info('ZapDrop IP room joined', {
                source: 'cf',
                family: peer.addressFamily === 6 ? 'v6' : (peer.addressFamily === 4 ? 'v4' : 'unknown'),
                roomPeers: roomSize
            });
        }
    }

    _onJoinStunRooms(peer, message) {
        if (peer.stunRoomsJoined || !Array.isArray(message.ips)) return;
        peer.stunRoomsJoined = true;

        const seenFamilies = new Set();
        for (const rawIp of message.ips.slice(0, 6)) {
            const computed = peer.computePublicDiscoveryRoom(rawIp);
            if (!computed || seenFamilies.has(computed.family)) continue;
            seenFamilies.add(computed.family);
            if (peer.addDiscoveryRoom(computed.roomId)) {
                this._joinRoom(peer, 'ip', computed.roomId);
                const roomSize = Object.keys(this._rooms[computed.roomId] || {}).length;
                console.info('ZapDrop IP room joined', {
                    source: 'stun',
                    family: computed.family === 6 ? 'v6' : 'v4',
                    roomPeers: roomSize
                });
            }
            if (seenFamilies.size >= 2) break;
        }
    }

    _joinSecretRoom(peer, roomSecret) {
        this._joinRoom(peer, 'secret', roomSecret);

        // add secret to peer
        peer.addRoomSecret(roomSecret);
    }

    _joinPublicRoom(peer, publicRoomId) {
        if (peer.publicRoomId === publicRoomId && this._rooms[publicRoomId]?.[peer.id] === peer) return;

        this._leavePublicRoom(peer);
        if (!this._rooms[publicRoomId]) {
            this._publicRoomReservations.set(publicRoomId, Date.now() + publicRoomRetentionMs);
            this._conf.onPublicRoomActive?.();
        }
        peer.publicRoomId = publicRoomId;
        this._joinRoom(peer, 'public-id', publicRoomId);
    }

    _joinRoom(peer, roomType, roomId) {
        // roomType: 'ip', 'secret' or 'public-id'
        if (this._rooms[roomId] && this._rooms[roomId][peer.id]) {
            // ensures that otherPeers never receive `peer-left` after `peer-joined` on reconnect.
            const existingPeer = this._rooms[roomId][peer.id];
            if (existingPeer !== peer) {
                this._disconnect(existingPeer);
            } else {
                this._leaveRoom(existingPeer, roomType, roomId);
            }
        }

        // if room doesn't exist, create it
        if (!this._rooms[roomId]) {
            this._rooms[roomId] = Object.create(null);
        }

        this._notifyPeers(peer, roomType, roomId);

        // add peer to room
        this._rooms[roomId][peer.id] = peer;
    }


    _leaveIpRoom(peer, disconnect = false) {
        for (const roomId of [...peer.discoveryRooms]) {
            this._leaveRoom(peer, 'ip', roomId, disconnect);
        }
    }

    _leaveSecretRoom(peer, roomSecret, disconnect = false) {
        this._leaveRoom(peer, 'secret', roomSecret, disconnect)

        //remove secret from peer
        peer.removeRoomSecret(roomSecret);
    }

    _leavePublicRoom(peer, disconnect = false, retain = disconnect) {
        const roomId = peer.publicRoomId;
        if (!roomId) return;

        peer.publicRoomId = null;
        this._leaveRoom(peer, 'public-id', roomId, disconnect);
        if (this._rooms[roomId]) return;

        if (retain) {
            this._publicRoomReservations.set(roomId, Date.now() + publicRoomRetentionMs);
        } else {
            this._publicRoomReservations.delete(roomId);
        }
    }

    _leaveRoom(peer, roomType, roomId, disconnect = false) {
        if (!this._rooms[roomId] || this._rooms[roomId][peer.id] !== peer) return;

        // remove peer from room
        delete this._rooms[roomId][peer.id];

        // delete room if empty and abort
        if (!Object.keys(this._rooms[roomId]).length) {
            delete this._rooms[roomId];
            return;
        }

        // notify all other peers that remain in room that peer left
        for (const otherPeerId in this._rooms[roomId]) {
            const otherPeer = this._rooms[roomId][otherPeerId];

            let msg = {
                type: 'peer-left',
                peerId: peer.id,
                roomType: roomType,
                roomId: roomId,
                disconnect: disconnect
            };

            this._send(otherPeer, msg);
        }
    }

    _notifyPeers(peer, roomType, roomId) {
        if (!this._rooms[roomId]) return;

        // notify all other peers that peer joined
        for (const otherPeerId in this._rooms[roomId]) {
            if (otherPeerId === peer.id) continue;
            const otherPeer = this._rooms[roomId][otherPeerId];

            let msg = {
                type: 'peer-joined',
                peer: peer.getInfo(),
                roomType: roomType,
                roomId: roomId
            };

            this._send(otherPeer, msg);
        }

        // notify peer about peers already in the room
        const otherPeers = [];
        for (const otherPeerId in this._rooms[roomId]) {
            if (otherPeerId === peer.id) continue;
            otherPeers.push(this._rooms[roomId][otherPeerId].getInfo());
        }

        let msg = {
            type: 'peers',
            peers: otherPeers,
            roomType: roomType,
            roomId: roomId
        };

        this._send(peer, msg);
    }

    _joinSecretRooms(peer, roomSecrets) {
        for (const secret of roomSecrets) {
            if (peer.roomSecrets.length >= 32) break;
            this._joinSecretRoom(peer, secret);
        }
    }

    _leaveAllSecretRooms(peer, disconnect = false) {
        for (const secret of [...peer.roomSecrets]) {
            this._leaveSecretRoom(peer, secret, disconnect);
        }
    }

    _send(peer, message) {
        if (!peer || peer.socket.readyState !== 1) return;
        try {
            peer.socket.send(JSON.stringify(message));
        } catch {
            this._disconnect(peer);
        }
    }

    _keepAlive(peer) {
        if (peer.closed) return;
        this._cancelKeepAlive(peer);
        const heartbeat = this._conf.heartbeat;
        const intervalMs = typeof heartbeat === 'object' && heartbeat.intervalMs > 0 ? heartbeat.intervalMs : 1000;
        const timeoutMs = typeof heartbeat === 'object' && heartbeat.timeoutMs > 0 ? heartbeat.timeoutMs : 5 * intervalMs;

        let state = this._keepAliveTimers.get(peer);
        if (!state) {
            state = {
                timer: 0,
                lastBeat: Date.now()
            };
            this._keepAliveTimers.set(peer, state);
        }

        if (Date.now() - state.lastBeat > timeoutMs) {
            // Disconnect peer if unresponsive
            this._disconnect(peer);
            return;
        }

        this._send(peer, { type: 'ping' });

        state.timer = setTimeout(() => this._keepAlive(peer), intervalMs);
    }

    _cancelKeepAlive(peer) {
        const state = this._keepAliveTimers.get(peer);
        if (state?.timer) {
            clearTimeout(state.timer);
            state.timer = 0;
        }
    }

    _setKeepAliveTimerToNow(peer) {
        const state = this._keepAliveTimers.get(peer);
        if (state) {
            state.lastBeat = Date.now();
        }
    }
}

