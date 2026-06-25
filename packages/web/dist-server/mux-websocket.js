/**
 * Multiplexed WebSocket server for terminal multiplexing.
 * Manages multiple terminal connections over a single persistent WebSocket.
 *
 * Session updates are delivered via polling of Next.js /api/sessions/patches
 * every 3s, then broadcast to all subscribed clients via WebSocket.
 */
import { WebSocketServer, WebSocket } from "ws";
import { homedir, userInfo } from "node:os";
import { spawn } from "node:child_process";
import { findTmux, resolveTmuxSession, validateSessionId } from "./tmux-utils.js";
/**
 * Manages polling of session patches from Next.js /api/sessions/patches.
 * Broadcasts to all subscribed callbacks.
 * Lazily starts polling on first subscriber, stops when the last one leaves.
 */
export class SessionBroadcaster {
    subscribers = new Set();
    errorSubscribers = new Set();
    intervalId = null;
    polling = false;
    baseUrl;
    constructor(nextPort) {
        this.baseUrl = `http://localhost:${nextPort}`;
    }
    /**
     * Subscribe to session patches and errors. Returns an unsubscribe function.
     * Sends an immediate snapshot to the new subscriber, then polling updates.
     */
    subscribe(callback, onError) {
        const wasEmpty = this.subscribers.size === 0;
        this.subscribers.add(callback);
        if (onError)
            this.errorSubscribers.add(onError);
        // Immediately send a one-off snapshot to just this new subscriber
        void this.fetchSnapshot().then((result) => {
            if (result.sessions && this.subscribers.has(callback)) {
                try {
                    callback(result.sessions);
                }
                catch {
                    // Isolate subscriber errors so one bad subscriber doesn't break others
                }
            }
            else if (result.error && onError && this.errorSubscribers.has(onError)) {
                try {
                    onError(result.error);
                }
                catch {
                    // Isolate subscriber errors
                }
            }
        });
        // Start polling if this is the first subscriber
        if (wasEmpty) {
            this.intervalId = setInterval(() => {
                if (this.polling)
                    return;
                this.polling = true;
                void this.fetchSnapshot()
                    .then((result) => {
                    if (result.sessions && this.intervalId !== null)
                        this.broadcast(result.sessions);
                    else if (result.error && this.intervalId !== null)
                        this.broadcastError(result.error);
                })
                    .finally(() => {
                    this.polling = false;
                });
            }, 3000);
        }
        return () => {
            this.subscribers.delete(callback);
            if (onError)
                this.errorSubscribers.delete(onError);
            if (this.subscribers.size === 0) {
                this.disconnect();
            }
        };
    }
    broadcast(sessions) {
        for (const callback of this.subscribers) {
            try {
                callback(sessions);
            }
            catch (err) {
                console.error("[MuxServer] Session broadcast subscriber threw:", err);
            }
        }
    }
    broadcastError(error) {
        for (const callback of this.errorSubscribers) {
            try {
                callback(error);
            }
            catch (err) {
                console.error("[MuxServer] Session error subscriber threw:", err);
            }
        }
    }
    /** One-shot HTTP fetch of the current session list. */
    async fetchSnapshot() {
        const controller = new AbortController();
        const timeoutId = setTimeout(() => controller.abort(), 4000);
        try {
            const res = await fetch(`${this.baseUrl}/api/sessions/patches`, {
                signal: controller.signal,
            });
            clearTimeout(timeoutId);
            if (!res.ok) {
                const msg = `Session fetch failed: HTTP ${res.status}`;
                console.warn(`[SessionBroadcaster] ${msg}`);
                return { sessions: null, error: msg };
            }
            const data = (await res.json());
            return { sessions: data.sessions ?? null, error: null };
        }
        catch (err) {
            clearTimeout(timeoutId);
            const msg = err instanceof Error ? err.message : String(err);
            console.warn("[SessionBroadcaster] fetchSnapshot error:", msg);
            return { sessions: null, error: msg };
        }
    }
    disconnect() {
        if (this.intervalId !== null) {
            clearInterval(this.intervalId);
            this.intervalId = null;
        }
    }
}
let ptySpawn;
/* eslint-enable @typescript-eslint/consistent-type-imports */
try {
    const nodePty = await import("node-pty");
    ptySpawn = nodePty.spawn;
}
catch (err) {
    console.warn("[MuxServer] node-pty not available — mux server will be disabled.", err);
}
const RING_BUFFER_MAX = 50 * 1024; // 50KB max per terminal
const WS_BUFFER_HIGH_WATERMARK = 64 * 1024; // 64KB
const MAX_REATTACH_ATTEMPTS = 3;
/**
 * TerminalManager manages PTY processes independently of WebSocket connections.
 * A single manager instance is shared across all mux connections.
 */
class TerminalManager {
    terminals = new Map();
    TMUX;
    constructor(tmuxPath) {
        this.TMUX = tmuxPath ?? findTmux();
    }
    terminalKey(id, projectId) {
        return projectId ? `${projectId}:${id}` : id;
    }
    /**
     * Open/attach to a terminal. If already open, just return.
     * If has subscribers but PTY crashed, re-attach.
     */
    open(id, projectId, tmuxName) {
        if (!validateSessionId(id)) {
            throw new Error(`Invalid session ID: ${id}`);
        }
        const key = this.terminalKey(id, projectId);
        const existing = this.terminals.get(key);
        const tmuxSessionId = tmuxName ??
            existing?.tmuxSessionId ??
            resolveTmuxSession(id, this.TMUX, undefined, undefined, projectId);
        if (!tmuxSessionId) {
            throw new Error(`Session not found: ${id}`);
        }
        // Get or create terminal entry
        let terminal = this.terminals.get(key);
        if (!terminal) {
            terminal = {
                id,
                tmuxSessionId,
                pty: null,
                subscribers: new Set(),
                exitCallbacks: new Set(),
                buffer: [],
                bufferBytes: 0,
                reattachAttempts: 0,
            };
            this.terminals.set(key, terminal);
        }
        // If PTY is already attached, we're done
        if (terminal.pty) {
            return tmuxSessionId;
        }
        // Enable mouse mode
        const exactTmuxTarget = `=${tmuxSessionId}`;
        const mouseProc = spawn(this.TMUX, ["set-option", "-t", exactTmuxTarget, "mouse", "on"]);
        mouseProc.on("error", (err) => {
            console.error(`[MuxServer] Failed to set mouse mode for ${tmuxSessionId}:`, err.message);
        });
        // Hide the status bar
        const statusProc = spawn(this.TMUX, ["set-option", "-t", exactTmuxTarget, "status", "off"]);
        statusProc.on("error", (err) => {
            console.error(`[MuxServer] Failed to hide status bar for ${tmuxSessionId}:`, err.message);
        });
        // Build environment
        const homeDir = process.env.HOME || homedir();
        const currentUser = process.env.USER || userInfo().username;
        const env = {
            HOME: homeDir,
            SHELL: process.env.SHELL || "/bin/bash",
            USER: currentUser,
            PATH: process.env.PATH || "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin",
            TERM: "xterm-256color",
            LANG: process.env.LANG || "en_US.UTF-8",
            TMPDIR: process.env.TMPDIR || "/tmp",
        };
        if (!ptySpawn) {
            throw new Error("node-pty not available");
        }
        // Spawn PTY
        const pty = ptySpawn(this.TMUX, ["attach-session", "-t", exactTmuxTarget], {
            name: "xterm-256color",
            cols: 80,
            rows: 24,
            cwd: homeDir,
            env,
        });
        terminal.pty = pty;
        // Wire up data events
        pty.onData((data) => {
            // Push to all subscribers — isolate each callback so a throw in one
            // (e.g. a closed ws.send) doesn't abort the loop or skip the buffer.
            for (const callback of terminal.subscribers) {
                try {
                    callback(data);
                }
                catch (err) {
                    console.error("[MuxServer] Subscriber callback threw:", err);
                }
            }
            // Append to ring buffer
            terminal.buffer.push(data);
            terminal.bufferBytes += Buffer.byteLength(data, "utf8");
            // Trim buffer if over limit
            while (terminal.bufferBytes > RING_BUFFER_MAX && terminal.buffer.length > 0) {
                const removed = terminal.buffer.shift() ?? "";
                terminal.bufferBytes -= Buffer.byteLength(removed, "utf8");
            }
        });
        // Handle PTY exit
        pty.onExit(({ exitCode }) => {
            console.log(`[MuxServer] PTY exited for ${id} with code ${exitCode}`);
            terminal.pty = null;
            // Re-attach if subscribers are still present, up to MAX_REATTACH_ATTEMPTS.
            // The cap prevents an unbounded respawn loop when the PTY crashes immediately
            // after every attach (e.g. resource exhaustion or a broken tmux session).
            if (terminal.subscribers.size > 0 && terminal.reattachAttempts < MAX_REATTACH_ATTEMPTS) {
                terminal.reattachAttempts += 1;
                console.log(`[MuxServer] Re-attaching to ${id} (attempt ${terminal.reattachAttempts}/${MAX_REATTACH_ATTEMPTS})`);
                try {
                    this.open(id, projectId, tmuxSessionId);
                    terminal.reattachAttempts = 0; // reset on successful attach
                    return; // re-attached — don't notify exit
                }
                catch (err) {
                    console.error(`[MuxServer] Failed to re-attach ${id}:`, err);
                }
            }
            else if (terminal.reattachAttempts >= MAX_REATTACH_ATTEMPTS) {
                console.error(`[MuxServer] Max re-attach attempts reached for ${id}, giving up`);
            }
            // Notify subscribers that the terminal has exited (re-attach failed or no subscribers)
            for (const cb of terminal.exitCallbacks) {
                cb(exitCode);
            }
        });
        console.log(`[MuxServer] Opened terminal ${id} (tmux: ${tmuxSessionId})`);
        return tmuxSessionId;
    }
    /**
     * Write data to the PTY if attached
     */
    write(id, data, projectId) {
        const terminal = this.terminals.get(this.terminalKey(id, projectId));
        if (terminal?.pty) {
            terminal.pty.write(data);
        }
    }
    /**
     * Resize the PTY if attached
     */
    resize(id, cols, rows, projectId) {
        const terminal = this.terminals.get(this.terminalKey(id, projectId));
        if (terminal?.pty) {
            terminal.pty.resize(cols, rows);
        }
    }
    /**
     * Subscribe to terminal data. Returns unsubscribe function.
     * Automatically opens the terminal if needed.
     * @param onExit - called when the PTY exits and cannot be re-attached
     */
    subscribe(id, projectId, callback, onExit) {
        // Ensure terminal is open
        this.open(id, projectId);
        const key = this.terminalKey(id, projectId);
        const terminal = this.terminals.get(key);
        if (!terminal) {
            throw new Error(`Failed to open terminal: ${id}`);
        }
        // Add subscriber
        terminal.subscribers.add(callback);
        if (onExit)
            terminal.exitCallbacks.add(onExit);
        // Return unsubscribe function
        return () => {
            terminal.subscribers.delete(callback);
            if (onExit)
                terminal.exitCallbacks.delete(onExit);
            // Kill PTY and clean up when the last subscriber leaves
            if (terminal.subscribers.size === 0) {
                if (terminal.pty) {
                    terminal.pty.kill();
                    terminal.pty = null;
                }
                this.terminals.delete(key);
            }
        };
    }
    /**
     * Get buffered data for a terminal
     */
    getBuffer(id, projectId) {
        const terminal = this.terminals.get(this.terminalKey(id, projectId));
        if (!terminal)
            return "";
        return terminal.buffer.join("");
    }
}
/**
 * Create a mux WebSocket server (noServer mode).
 * Returns the WebSocketServer instance for manual upgrade routing.
 */
export function createMuxWebSocket(tmuxPath) {
    if (!ptySpawn) {
        console.warn("[MuxServer] node-pty not available — mux WebSocket will be disabled");
        return null;
    }
    const terminalManager = new TerminalManager(tmuxPath);
    const nextPort = process.env.PORT || "3000";
    const broadcaster = new SessionBroadcaster(nextPort);
    const wss = new WebSocketServer({ noServer: true });
    wss.on("connection", (ws) => {
        console.log("[MuxServer] New mux connection");
        const subscriptions = new Map();
        let sessionUnsubscribe = null;
        let missedPongs = 0;
        const MAX_MISSED_PONGS = 3;
        // Heartbeat: send native WebSocket ping every 15s.
        // Browsers automatically respond to native pings with pong frames —
        // no application-level code is needed on the client side.
        const heartbeatInterval = setInterval(() => {
            if (ws.readyState === WebSocket.OPEN) {
                // Send the ping first so it counts as a sent-but-unanswered probe
                ws.ping();
                missedPongs += 1;
                if (missedPongs >= MAX_MISSED_PONGS) {
                    console.log("[MuxServer] Too many missed pongs, terminating connection");
                    ws.terminate();
                }
            }
        }, 15_000);
        // Native pong resets the missed counter
        ws.on("pong", () => {
            missedPongs = 0;
        });
        /**
         * Handle incoming messages
         */
        ws.on("message", (data) => {
            try {
                const msg = JSON.parse(data.toString("utf8"));
                if (msg.ch === "system") {
                    if (msg.type === "ping") {
                        const pong = { ch: "system", type: "pong" };
                        ws.send(JSON.stringify(pong));
                    }
                }
                else if (msg.ch === "terminal") {
                    const { id, type } = msg;
                    const projectId = "projectId" in msg ? msg.projectId : undefined;
                    const subscriptionKey = projectId ? `${projectId}:${id}` : id;
                    try {
                        if (type === "open") {
                            // Validate session exists
                            terminalManager.open(id, projectId, "tmuxName" in msg ? msg.tmuxName : undefined);
                            // Send opened confirmation (idempotent — safe to send on re-open)
                            const openedMsg = {
                                ch: "terminal",
                                id,
                                type: "opened",
                                ...(projectId && { projectId }),
                            };
                            ws.send(JSON.stringify(openedMsg));
                            // Subscribe and send history buffer only for new subscribers.
                            // Skipping the buffer on re-open prevents duplicate output when
                            // MuxProvider re-sends open for all terminals on reconnect.
                            if (!subscriptions.has(subscriptionKey)) {
                                // Send buffered history to catch up the new subscriber
                                const buffer = terminalManager.getBuffer(id, projectId);
                                if (buffer) {
                                    const bufferMsg = {
                                        ch: "terminal",
                                        id,
                                        type: "data",
                                        data: buffer,
                                        ...(projectId && { projectId }),
                                    };
                                    ws.send(JSON.stringify(bufferMsg));
                                }
                                const unsub = terminalManager.subscribe(id, projectId, (data) => {
                                    const dataMsg = {
                                        ch: "terminal",
                                        id,
                                        type: "data",
                                        data,
                                        ...(projectId && { projectId }),
                                    };
                                    if (ws.readyState === WebSocket.OPEN) {
                                        ws.send(JSON.stringify(dataMsg));
                                    }
                                }, (exitCode) => {
                                    const exitedMsg = {
                                        ch: "terminal",
                                        id,
                                        type: "exited",
                                        code: exitCode,
                                        ...(projectId && { projectId }),
                                    };
                                    if (ws.readyState === WebSocket.OPEN) {
                                        ws.send(JSON.stringify(exitedMsg));
                                    }
                                });
                                subscriptions.set(subscriptionKey, unsub);
                            }
                        }
                        else if (type === "data" && "data" in msg) {
                            terminalManager.write(id, msg.data, projectId);
                        }
                        else if (type === "resize" && "cols" in msg && "rows" in msg) {
                            terminalManager.resize(id, msg.cols, msg.rows, projectId);
                        }
                        else if (type === "close") {
                            // Unsubscribe this client only — TerminalManager is shared across
                            // all mux connections so we must not kill the PTY here.
                            const unsub = subscriptions.get(subscriptionKey);
                            if (unsub) {
                                unsub();
                                subscriptions.delete(subscriptionKey);
                            }
                        }
                    }
                    catch (err) {
                        if (ws.readyState === WebSocket.OPEN) {
                            const errorMsg = {
                                ch: "terminal",
                                id,
                                type: "error",
                                message: err instanceof Error ? err.message : String(err),
                                ...(projectId && { projectId }),
                            };
                            ws.send(JSON.stringify(errorMsg));
                        }
                    }
                }
                else if (msg.ch === "subscribe") {
                    if (msg.topics.includes("sessions") && !sessionUnsubscribe) {
                        sessionUnsubscribe = broadcaster.subscribe((sessions) => {
                            if (ws.readyState !== WebSocket.OPEN)
                                return;
                            if (ws.bufferedAmount > WS_BUFFER_HIGH_WATERMARK) {
                                console.warn("[MuxServer] Skipping session snapshot — socket backpressured");
                                return;
                            }
                            const snapMsg = { ch: "sessions", type: "snapshot", sessions };
                            ws.send(JSON.stringify(snapMsg));
                        }, (error) => {
                            if (ws.readyState !== WebSocket.OPEN)
                                return;
                            const errMsg = { ch: "sessions", type: "error", error };
                            ws.send(JSON.stringify(errMsg));
                        });
                    }
                }
            }
            catch (err) {
                console.error("[MuxServer] Failed to parse message:", err);
                const errorMsg = {
                    ch: "system",
                    type: "error",
                    message: "Invalid message format",
                };
                if (ws.readyState === WebSocket.OPEN) {
                    ws.send(JSON.stringify(errorMsg));
                }
            }
        });
        /**
         * Handle connection close
         */
        ws.on("close", () => {
            console.log("[MuxServer] Mux connection closed");
            clearInterval(heartbeatInterval);
            sessionUnsubscribe?.();
            sessionUnsubscribe = null;
            for (const unsub of subscriptions.values()) {
                unsub();
            }
            subscriptions.clear();
        });
        // In the ws library, "error" is always followed by "close", so the close
        // handler below handles all cleanup.  Log the error here and nothing more.
        ws.on("error", (err) => {
            console.error("[MuxServer] WebSocket error:", err.message);
        });
    });
    console.log("[MuxServer] Mux WebSocket server created (noServer mode)");
    return wss;
}
