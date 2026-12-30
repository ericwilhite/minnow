import { expect, it } from "vitest";
import { mulberry32, seedsFor } from "../testing/seeds.js";
import { Fifo } from "./fifo.js";

it.each(seedsFor("fifo", [0x51f0, 0x51f1]))("holds what an array would (%i)", (seed) => {
  const random = mulberry32(seed);
  const queue = new Fifo<{ readonly id: number }>();
  let model: Array<{ readonly id: number }> = [];
  for (let id = 0; id < 20_000; id++) {
    // Fills for a while, then empties for a while.
    if (random() < (Math.floor(id / 500) % 2 === 0 ? 0.8 : 0.2)) {
      const entry = { id };
      queue.push(entry);
      model.push(entry);
    } else expect(queue.take()).toBe(model.shift());
    expect(queue.size).toBe(model.length);
    expect(queue.peek()).toBe(model[0]);
    if (random() < 0.001) {
      expect([...queue]).toEqual(model);
      expect(queue.takeAll()).toEqual(model);
      model = [];
    }
  }
});
