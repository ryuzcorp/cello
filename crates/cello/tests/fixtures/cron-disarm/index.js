import { DurableObject } from 'cloudflare:workers';

export class Cell extends DurableObject {
  async fetch() {
    return new Response('ok');
  }
}

export default {
  fetch(req, env) {
    return env.CELL.get(env.CELL.idFromName('cell')).fetch(req);
  },
  async scheduled(controller) {
    console.log(`cron-disarm: scheduled ran for ${controller.cron}`);
  },
};
