// Modified by Ryuz Corp (Cello): cancelled-request lazy-init regression fixture (upstream #294). Apache-2.0.
import { DurableObject } from 'cloudflare:workers';

// Lazily started work shared by every request to the object: the
// usual `this.ready ??= init()` shape. A cancelled request must leave it
// running: workerd keeps the event alive after the disconnect, the timer
// fires at its deadline, and every waiter — the gone client included —
// observes the resolution.
export class Lazy extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === '/started') {
      // Handshake for the abort: reports whether the lazy init the
      // cancelled request must be inside of has actually started.
      return new Response(this.ready ? 'yes' : 'no');
    }
    if (url.pathname === '/done-marker') {
      // How many /timer handlers ran past the shared await. The retry
      // accounts for one; two proves the cancelled handler completed
      // into the void instead of dying with the disconnect.
      return new Response(String(this.timerCompletions ?? 0));
    }
    if (url.pathname === '/timer') {
      // Short enough for a test, long enough that the abort provably lands
      // mid-flight and the retry proves natural completion: an early-fired
      // init would answer in milliseconds (see the test's elapsed bound).
      this.ready ??= new Promise((resolve) => setTimeout(() => resolve('timer fired'), 3_000));
    }
    const value = await this.ready;
    if (url.pathname === '/timer') this.timerCompletions = (this.timerCompletions ?? 0) + 1;
    return new Response(value);
  }
}

export default {
  fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === '/health') return new Response('ok');
    return env.LAZY.get(env.LAZY.idFromName('one')).fetch(request);
  },
};
