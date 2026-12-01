class BrowserTabsConnector {
    constructor() {
        if (!('BroadcastChannel' in window)) return;

        try {
            this.bc = new BroadcastChannel('pairdrop');
            this.bc.addEventListener('message', e => this._onMessage(e));
            Events.on('broadcast-send', e => this._broadcastSend(e.detail));
        } catch {
            this.bc = null;
        }
    }

    _broadcastSend(message) {
        if (!this.bc) return;
        try {
            this.bc.postMessage(message);
        } catch {
            // BroadcastChannel may be unavailable in restricted contexts.
        }
    }

    _onMessage(e) {
        console.log('Broadcast:', e.data)
        switch (e.data.type) {
            case 'self-display-name-changed':
                Events.fire('self-display-name-changed', e.data.detail);
                break;
        }
    }

    static _readPeerIds() {
        try {
            const parsed = JSON.parse(localStorage.getItem('peer_ids_browser'));
            return Array.isArray(parsed) ? parsed : [];
        } catch {
            return Array.isArray(BrowserTabsConnector._memoryPeerIds) ? BrowserTabsConnector._memoryPeerIds : [];
        }
    }

    static _writePeerIds(peerIds) {
        BrowserTabsConnector._memoryPeerIds = peerIds;
        try {
            localStorage.setItem('peer_ids_browser', JSON.stringify(peerIds));
        } catch {
            // Fall back to in-memory tracking when third-party storage is blocked.
        }
    }

    static _readSessionPeerId(fallbackPeerId = null) {
        try {
            return sessionStorage.getItem('peer_id') || fallbackPeerId || BrowserTabsConnector._memoryPeerId || null;
        } catch {
            return fallbackPeerId || BrowserTabsConnector._memoryPeerId || null;
        }
    }

    static peerIsSameBrowser(peerId) {
        const peerIdsBrowser = BrowserTabsConnector._readPeerIds();
        return peerIdsBrowser.indexOf(peerId) !== -1;
    }

    static async addPeerIdToLocalStorage(fallbackPeerId = null) {
        const peerId = BrowserTabsConnector._readSessionPeerId(fallbackPeerId);
        if (!peerId) return false;
        BrowserTabsConnector._memoryPeerId = peerId;

        let peerIdsBrowser = [...BrowserTabsConnector._readPeerIds(), peerId].filter(onlyUnique);
        BrowserTabsConnector._writePeerIds(peerIdsBrowser);

        return peerIdsBrowser;
    }

    static async removePeerIdFromLocalStorage(peerId) {
        if (!peerId) return peerId;
        const peerIdsBrowser = [...BrowserTabsConnector._readPeerIds()];
        const index = peerIdsBrowser.indexOf(peerId);
        if (index !== -1) {
            peerIdsBrowser.splice(index, 1);
            BrowserTabsConnector._writePeerIds(peerIdsBrowser);
        }
        return peerId;
    }


    static async removeOtherPeerIdsFromLocalStorage(fallbackPeerId = null) {
        const peerId = BrowserTabsConnector._readSessionPeerId(fallbackPeerId);
        if (!peerId) return false;

        let peerIdsBrowser = [peerId];
        BrowserTabsConnector._writePeerIds(peerIdsBrowser);
        return peerIdsBrowser;
    }
}