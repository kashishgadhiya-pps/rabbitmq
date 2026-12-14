/**
 * LEVEL 6 - RESILIENT CONNECTION (rabbit-client.js)
 *
 * amqplib does NOT reconnect by itself. If RabbitMQ restarts, the network
 * blips, or a channel error closes the connection, your app is silently
 * dead until you restart it. This small class fixes that:
 *
 *   1. ONE long-lived connection + ONE channel per client (not per message)
 *   2. Reconnects automatically with exponential backoff + jitter
 *   3. Re-runs your setup (declare topology, start consuming) after EVERY
 *      reconnect, because a new connection has no subscriptions
 *   4. Names the connection, so you can find it in the management UI
 *   5. Closes cleanly on stop()
 *
 * Usage:
 *   const client = new RabbitClient({ name: "my-service", confirm: false });
 *   client.onReady(async (channel) => { ...declare + consume... });
 *   await client.start();
 *   ...
 *   await client.stop();
 */

const amqp = require("amqplib");

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

class RabbitClient {
  constructor({
    name = "app",
    url = process.env.RABBITMQ_URL,
    confirm = false,       // true -> confirm channel (publishers, Level 4)
    minDelayMs = 1000,     // first retry waits ~1s
    maxDelayMs = 30000,    // never wait longer than ~30s between tries
  } = {}) {
    if (!url) {
      url = "amqp://guest:guest@localhost:5672";
      console.warn(`[${name}] RABBITMQ_URL is not set, falling back to ${url}`);
    }

    this.name = name;
    this.url = url;
    this.confirm = confirm;
    this.minDelayMs = minDelayMs;
    this.maxDelayMs = maxDelayMs;

    this.connection = null;
    this.channel = null;
    this.readyHandlers = [];
    this.closing = false;
    this.reconnecting = false;
    this.attempt = 0;
    this.connectedAt = 0;
  }

  // Register setup code. It runs after EVERY successful (re)connect.
  onReady(handler) {
    this.readyHandlers.push(handler);
  }

  async start() {
    this.closing = false;
    await this._connectWithRetry();
  }

  // Keep trying until connected (or until stop() is called).
  async _connectWithRetry() {
    while (!this.closing) {
      try {
        await this._open();
        return;
      } catch (err) {
        this.attempt++;
        const delay = this._backoff();
        console.error(
          `[${this.name}] connect/setup failed: ${err.message} -> retry #${this.attempt} in ${(delay / 1000).toFixed(1)}s`
        );
        await sleep(delay);
      }
    }
  }

  // Exponential backoff with jitter: 1s, 2s, 4s, 8s ... capped at maxDelayMs.
  // Jitter (randomness) stops 100 services from reconnecting at the same
  // instant and hammering a broker that just came back.
  _backoff() {
    const exp = Math.min(this.maxDelayMs, this.minDelayMs * 2 ** (this.attempt - 1));
    return exp / 2 + Math.random() * (exp / 2);
  }

  async _open() {
    // clientProperties.connection_name shows up in the management UI
    // (Connections tab), so you can tell your services apart.
    // Heartbeats are set in the URL: amqp://...?heartbeat=30
    const connection = await amqp.connect(this.url, {
      clientProperties: { connection_name: this.name },
    });

    try {
      connection.on("error", (err) =>
        console.error(`[${this.name}] connection error: ${err.message}`)
      );
      connection.on("close", () => this._onClosed(connection));

      const channel = this.confirm
        ? await connection.createConfirmChannel()
        : await connection.createChannel();

      channel.on("error", (err) =>
        console.error(`[${this.name}] channel error: ${err.message}`)
      );

      // A channel error (e.g. 406) closes only the channel, leaving a
      // "zombie" connection with no channel. Simplest safe fix: close the
      // whole connection so the normal reconnect path rebuilds everything.
      channel.on("close", () => {
        if (!this.closing && this.channel === channel) {
          connection.close().catch(() => {});
        }
      });

      // Messages published with mandatory:true that no queue accepted.
      channel.on("return", (msg) =>
        console.warn(
          `[${this.name}] UNROUTABLE message returned: key=[${msg.fields.routingKey}] ${msg.fields.replyText}`
        )
      );

      // Run the user's setup (declare topology, consume, ...).
      for (const handler of this.readyHandlers) {
        await handler(channel);
      }

      if (this.closing) {
        await connection.close().catch(() => {});
        return;
      }

      this.connection = connection;
      this.channel = channel;
      this.connectedAt = Date.now();
      console.log(`[${this.name}] connected and ready`);
    } catch (err) {
      await connection.close().catch(() => {});
      throw err;
    }
  }

  _onClosed(connection) {
    // Ignore closes of connections we already replaced or never finished.
    if (this.connection !== connection) return;

    this.connection = null;
    this.channel = null;

    // If it had been stable for 10s+, forget previous failures.
    if (Date.now() - this.connectedAt > 10000) this.attempt = 0;

    console.warn(`[${this.name}] connection closed`);
    if (this.closing || this.reconnecting) return;

    this.reconnecting = true;
    this._connectWithRetry()
      .catch((err) => console.error(`[${this.name}] reconnect loop crashed: ${err.message}`))
      .finally(() => {
        this.reconnecting = false;
      });
  }

  // Force a fresh connection (used when the broker cancels our consumer).
  forceReconnect() {
    if (this.connection) this.connection.close().catch(() => {});
  }

  // Publish and wait for the broker's confirm (needs confirm: true).
  // Rejects if we are disconnected or the broker nacks the message.
  publish(exchange, routingKey, content, options = {}) {
    const channel = this.channel;
    if (!channel || !this.confirm) {
      return Promise.reject(new Error("not connected (or not a confirm channel)"));
    }
    return new Promise((resolve, reject) => {
      channel.publish(
        exchange,
        routingKey,
        content,
        { persistent: true, mandatory: true, ...options },
        (err) => (err ? reject(err) : resolve())
      );
    });
  }

  async stop() {
    this.closing = true;
    const { channel, connection } = this;
    this.channel = null;
    this.connection = null;
    try { if (channel) await channel.close(); } catch {}
    try { if (connection) await connection.close(); } catch {}
  }
}

module.exports = { RabbitClient, sleep };