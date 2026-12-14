import { DurableObject } from 'cloudflare:workers';

// `/hold` occupies the node's only resident slot until its client goes
// away, which is how the test makes a cron arm fail without fault
// injection: the reserved cron cell cannot activate while it is held.
export class Cell extends DurableObject {
  async fetch() {
    console.log('cron-rearm: holding the resident slot');
    await new Promise(() => {});
    return new Response('unreachable');
  }
}

export default {
  fetch(req, env) {
    return env.CELL.get(env.CELL.idFromName('held')).fetch(req);
  },
  async scheduled(controller) {
    console.log(`cron-rearm: scheduled ran for ${controller.cron}`);
  },
};
