import {Buffer} from 'node:buffer';
import {DurableObject} from 'cloudflare:workers';
import PairDropWsServer from '../server/ws-server.js';

const site = 'https://muraljp.com';
const buttonNames = ['donation', 'twitter', 'mastodon', 'bluesky', 'custom', 'privacypolicy'];

export default {
    async fetch(request, env) {
        const url = new URL(request.url);
        if (url.pathname === '/server') {
            if (request.method !== 'GET' || request.headers.get('Upgrade')?.toLowerCase() !== 'websocket') {
                return new Response('WebSocket required', {status: 426});
            }
            if (request.headers.get('Origin') !== url.origin) {
                return new Response('Forbidden', {status: 403});
            }
            return env.SIGNALING.getByName('zapdrop').fetch(request);
        }

        if (request.method !== 'GET' && request.method !== 'HEAD') {
            return new Response('Method not allowed', {status: 405, headers: {Allow: 'GET, HEAD'}});
        }
        if (url.pathname === '/config') {
            return Response.json({
                signalingServer: false,
                buttons: Object.fromEntries(buttonNames.map(name => [name + '_button', {active: 'false'}]))
            }, {headers: {'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff'}});
        }

        const asset = await env.ASSETS.fetch(request);
        const headers = new Headers(asset.headers);
        const socketOrigin = (url.protocol === 'https:' ? 'wss://' : 'ws://') + url.host;
        headers.set('Content-Security-Policy', [
            "default-src 'self'",
            "script-src 'self'",
            "style-src 'self' 'unsafe-inline'",
            "connect-src 'self' " + socketOrigin,
            "img-src 'self' data: blob:",
            "media-src 'self' blob:",
            "worker-src 'self' blob:",
            "object-src 'none'",
            "base-uri 'none'",
            "form-action 'self'",
            "frame-ancestors " + site + " https://www.muraljp.com"
        ].join('; '));
        headers.set('Permissions-Policy', 'camera=(), microphone=(), geolocation=(), payment=()');
        headers.set('X-Content-Type-Options', 'nosniff');
        headers.set('Referrer-Policy', 'no-referrer');
        return new Response(asset.body, {status: asset.status, headers});
    }
};

export class ZapDropSignaling extends DurableObject {
    constructor(ctx, env) {
        super(ctx, env);
        this.signaling = new PairDropWsServer({
            heartbeat: false,
            wsFallback: false,
            discoverIpv6Subnet: true,
            rtcConfig: {iceServers: [{urls: ['stun:stun.cloudflare.com:3478', 'stun:stun.l.google.com:19302']}]}
        });
        this.activeConnections = 0;
        this.connectionsByAddress = new Map();
    }

    fetch(request) {
        const address = request.headers.get('CF-Connecting-IP') || '';
        const count = this.connectionsByAddress.get(address) || 0;
        if (this.activeConnections >= 400 || count >= 25) {
            return new Response('Connection limit reached', {status: 429});
        }

        const [client, server] = Object.values(new WebSocketPair());
        server.accept();
        this.activeConnections++;
        this.connectionsByAddress.set(address, count + 1);
        let released = false;
        const release = () => {
            if (released) return;
            released = true;
            this.activeConnections--;
            const remaining = this.connectionsByAddress.get(address) - 1;
            if (remaining) this.connectionsByAddress.set(address, remaining);
            else this.connectionsByAddress.delete(address);
        };
        server.addEventListener('close', release);
        server.addEventListener('error', release);

        this.signaling.connect({
            get readyState() {
                return server.readyState;
            },
            on(event, handle) {
                if (event === 'message') {
                    server.addEventListener(event, ({data}) => {
                        if (typeof data !== 'string' || Buffer.byteLength(data) > 24 * 1024) {
                            server.close(1009, 'Invalid message size');
                            return;
                        }
                        handle(data);
                    });
                } else {
                    server.addEventListener(event, handle);
                }
            },
            send(message) {
                server.send(message);
            },
            terminate() {
                release();
                if (server.readyState === 1 || server.readyState === 2) server.close(1000);
            }
        }, {
            url: request.url,
            headers: {
                'cf-connecting-ip': address,
                'user-agent': (request.headers.get('User-Agent') || '').slice(0, 512)
            },
            socket: {remoteAddress: address}
        });

        return new Response(null, {status: 101, webSocket: client});
    }
}
