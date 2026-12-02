import crypto from "crypto";
import {isIP} from "node:net";
import parser from "ua-parser-js";
import {animals, colors, uniqueNamesGenerator} from "unique-names-generator";
import {cyrb53, hasher} from "./helper.js";

function ipv6Network(address) {
    const [left, right] = address.split('::');
    const head = left ? left.split(':') : [];
    const tail = right ? right.split(':') : [];
    const expanded = right === undefined
        ? head
        : [...head, ...Array(8 - head.length - tail.length).fill('0'), ...tail];
    return expanded.slice(0, 4).map(group => Number.parseInt(group, 16).toString(16)).join(':');
}

export default class Peer {

    constructor(socket, request, conf) {
        this.conf = conf

        // set socket
        this.socket = socket;

        // set remote ip
        this._setIP(request);

        // set peer id
        this._setPeerId(request);

        // is WebRTC supported
        this._setRtcSupported(request);

        // set name
        this._setName(request);

        this.roomSecrets = [];
        this.pairKey = null;

        this.publicRoomId = null;
    }

    _setIP(request) {
        if (request.headers['cf-connecting-ip']) {
            this.ip = request.headers['cf-connecting-ip'].split(/\s*,\s*/)[0];
        }
        else if (request.headers['x-forwarded-for']) {
            this.ip = request.headers['x-forwarded-for'].split(/\s*,\s*/)[0];
        }
        else {
            this.ip = request.socket.remoteAddress ?? '';
        }

        // remove the prefix used for IPv4-translated addresses
        this.ip = this.ip.trim();
        if (this.ip.toLowerCase().startsWith("::ffff:") && isIP(this.ip.slice(7)) === 4) {
            this.ip = this.ip.slice(7);
        }
        const addressFamily = isIP(this.ip);

        let ipv6_was_localized = false;
        if (this.conf.ipv6Localize && this.ip.includes(':')) {
            this.ip = this.ip.split(':',this.conf.ipv6Localize).join(':');
            ipv6_was_localized = true;
        }

        if (this.conf.debugMode) {
            console.debug("\n");
            console.debug("----DEBUGGING-PEER-IP-START----");
            console.debug("remoteAddress:", request.connection.remoteAddress);
            console.debug("x-forwarded-for:", request.headers['x-forwarded-for']);
            console.debug("cf-connecting-ip:", request.headers['cf-connecting-ip']);
            if (ipv6_was_localized) {
                console.debug("IPv6 client IP was localized to", this.conf.ipv6Localize, this.conf.ipv6Localize > 1 ? "segments" : "segment");
            }
            console.debug("PairDrop uses:", this.ip);
            console.debug("IP is private:", this.ipIsPrivate(this.ip));
            console.debug("if IP is private, '127.0.0.1' is used instead");
            console.debug("----DEBUGGING-PEER-IP-END----");
        }

        // IPv4 and IPv6 use different values to refer to localhost
        // put all peers on the same network as the server into the same room as well
        if (this.ip === '::1' || this.ipIsPrivate(this.ip)) {
            this.ip = '127.0.0.1';
        }
        const network = this.conf.discoverIpv6Subnet && addressFamily === 6 && this.ip.includes(':')
            ? ipv6Network(new URL('http://[' + this.ip + ']/').hostname.slice(1, -1))
            : this.ip;
        // Keep the network key separate from per-address limits and from printable room secrets.
        this.addressFamily = addressFamily;
        this.discoveryRoom = addressFamily ? 'ip:' + hasher.hashCodeSalted(network).slice(0, 40) : null;
        this.discoveryRooms = this.discoveryRoom ? [this.discoveryRoom] : [];
        this.ip = hasher.hashCodeSalted(this.ip);
    }

    computePublicDiscoveryRoom(rawIp) {
        if (typeof rawIp !== 'string') return null;
        let ip = rawIp.trim();
        if (ip.toLowerCase().startsWith('::ffff:') && isIP(ip.slice(7)) === 4) {
            ip = ip.slice(7);
        }
        const family = isIP(ip);
        if (!family) return null;
        if (ip === '::1' || ip === '::' || ip.startsWith('127.') || ip.startsWith('0.') || ip.startsWith('169.254.') || this.ipIsPrivate(ip)) {
            return null;
        }
        const network = this.conf.discoverIpv6Subnet && family === 6 && ip.includes(':')
            ? ipv6Network(new URL('http://[' + ip + ']/').hostname.slice(1, -1))
            : ip;
        return {
            family,
            roomId: 'ip:' + hasher.hashCodeSalted(network).slice(0, 40)
        };
    }

    addDiscoveryRoom(roomId) {
        if (roomId && !this.discoveryRooms.includes(roomId)) {
            this.discoveryRooms.push(roomId);
            return true;
        }
        return false;
    }

    ipIsPrivate(ip) {
        // if ip is IPv4
        if (!ip.includes(":")) {
            //         10.0.0.0 - 10.255.255.255        ||   172.16.0.0 - 172.31.255.255                          ||    192.168.0.0 - 192.168.255.255
            return /^(10)\.(.*)\.(.*)\.(.*)$/.test(ip) || /^(172)\.(1[6-9]|2[0-9]|3[0-1])\.(.*)\.(.*)$/.test(ip) || /^(192)\.(168)\.(.*)\.(.*)$/.test(ip)
        }

        // else: ip is IPv6
        const firstWord = ip.split(":").find(el => !!el); //get first not empty word

        if (/^fe[c-f][0-f]$/.test(firstWord)) {
            // The original IPv6 Site Local addresses (fec0::/10) are deprecated. Range: fec0 - feff
            return true;
        }

        // These days Unique Local Addresses (ULA) are used in place of Site Local.
        // Range: fc00 - fcff
        else if (/^fc[0-f]{2}$/.test(firstWord)) {
            return true;
        }

        // Range: fd00 - fcff
        else if (/^fd[0-f]{2}$/.test(firstWord)) {
            return true;
        }

        // Link local addresses (prefixed with fe80) are not routable
        else if (firstWord === "fe80") {
            return true;
        }

        // Discard Prefix
        else if (firstWord === "100") {
            return true;
        }

        // Any other IP address is not Unique Local Address (ULA)
        return false;
    }

    _setPeerId(request) {
        const searchParams = new URL(request.url, "http://server").searchParams;
        let peerId = searchParams.get('peer_id');
        let peerIdHash = searchParams.get('peer_id_hash');
        if (peerId && Peer.isValidUuid(peerId) && this.isPeerIdHashValid(peerId, peerIdHash)) {
            this.id = peerId;
        } else {
            this.id = crypto.randomUUID();
        }
    }

    _setRtcSupported(request) {
        const searchParams = new URL(request.url, "http://server").searchParams;
        this.rtcSupported = searchParams.get('webrtc_supported') === "true";
    }

    _setName(req) {
        let ua = parser(req.headers['user-agent']);

        let deviceName = '';

        if (ua.os && ua.os.name) {
            deviceName = ua.os.name.replace('Mac OS', 'Mac') + ' ';
        }

        if (ua.device.model && ua.device.model !== 'Macintosh') {
            deviceName += ua.device.model;
        } else if (ua.browser.name) {
            deviceName += ua.browser.name;
        } else if (ua.device.model) {
            deviceName += ua.device.model;
        }

        if (!deviceName) {
            deviceName = 'Unknown Device';
        }

        const displayName = uniqueNamesGenerator({
            length: 2,
            separator: ' ',
            dictionaries: [colors, animals],
            style: 'capital',
            seed: cyrb53(this.id)
        })

        this.name = {
            model: ua.device.model,
            os: ua.os.name,
            browser: ua.browser.name,
            type: ua.device.type,
            deviceName,
            displayName
        };
    }

    getInfo() {
        return {
            id: this.id,
            name: this.name,
            rtcSupported: this.rtcSupported
        }
    }

    static isValidUuid(uuid) {
        return /^([0-9]|[a-f]){8}-(([0-9]|[a-f]){4}-){3}([0-9]|[a-f]){12}$/.test(uuid);
    }

    getPeerIdHash(peerId = this.id) {
        const sign = this.conf.signPeerId || hasher.hashCodeSalted;
        return sign(peerId);
    }

    isPeerIdHashValid(peerId, peerIdHash) {
        if (typeof peerIdHash !== 'string' || !/^[a-f0-9]{64}$/.test(peerIdHash)) return false;
        return crypto.timingSafeEqual(
            Buffer.from(peerIdHash, 'hex'),
            Buffer.from(this.getPeerIdHash(peerId), 'hex')
        );
    }

    addRoomSecret(roomSecret) {
        if (!this.roomSecrets.includes(roomSecret)) {
            this.roomSecrets.push(roomSecret);
        }
    }

    removeRoomSecret(roomSecret) {
        const index = this.roomSecrets.indexOf(roomSecret);
        if (index !== -1) this.roomSecrets.splice(index, 1);
    }
}