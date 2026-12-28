/** `ChannelPort` keeps what the protocol relies on in a `MessagePort` (its module comment). */
import { afterEach, expect, it } from "vitest";
import { sleep, until } from "../async.test-support.js";
import { ChannelPort } from "./channel-port.js";

const channels: BroadcastChannel[] = [];
afterEach(() => {
  for (const channel of channels.splice(0)) channel.close();
});

function open(name: string): BroadcastChannel {
  const channel = new BroadcastChannel(name);
  channels.push(channel);
  return channel;
}

function receiver(name: string): unknown[] {
  const heard: unknown[] = [];
  new ChannelPort(open(name)).onmessage = (event) => {
    heard.push(event.data);
  };
  return heard;
}

it("delivers copies in order, and detaches what a caller transfers", async () => {
  const heard = receiver("channel-port-order");
  const port = new ChannelPort(open("channel-port-order"));
  const bytes = new Uint8Array([1, 2, 3]);
  const row = { n: 1n };
  port.postMessage({ bytes }, [bytes.buffer]);
  port.postMessage(row);
  row.n = 2n;
  port.postMessage(row);
  expect(bytes.byteLength).toBe(0);
  await until(() => heard.length === 3);
  expect(heard).toEqual([{ bytes: new Uint8Array([1, 2, 3]) }, { n: 1n }, { n: 2n }]);
});

it("is silent after a message that the channel lost, never one message short", async () => {
  const heard = receiver("channel-port-gap");
  const channel = open("channel-port-gap");
  const post = channel.postMessage.bind(channel);
  const port = new ChannelPort(channel);
  port.postMessage("first");
  channel.postMessage = () => undefined;
  port.postMessage("lost");
  channel.postMessage = post;
  port.postMessage("after");
  await until(() => heard.length > 0);
  await sleep(50);
  expect(heard).toEqual(["first"]);
});

it("ignores a message after close, as a MessagePort does", async () => {
  const heard = receiver("channel-port-closed");
  const port = new ChannelPort(open("channel-port-closed"));
  port.postMessage("last");
  port.close();
  port.postMessage("after");
  await until(() => heard.length > 0);
  await sleep(20);
  expect(heard).toEqual(["last"]);
});

it("a client stays with the owner that answered first, and two owners do not hear each other", async () => {
  const name = "channel-port-owners";
  const client = new ChannelPort(open(name));
  const owners = ["first", "second"].map((id) => new ChannelPort(open(name), id));
  const heard: unknown[][] = [[], [], []];
  for (const [at, port] of [client, ...owners].entries())
    port.onmessage = (event) => {
      heard[at]?.push(event.data);
    };
  for (const [at, port] of owners.entries()) {
    port.postMessage(`linked ${String(at)}`);
    await until(() => heard[0]?.length === 1);
  }
  client.postMessage("hello");
  await until(() => heard[1]?.length === 1);
  for (const [at, port] of [...owners.entries()].reverse())
    port.postMessage(`answer ${String(at)}`);
  await until(() => heard[0]?.length === 2);
  await sleep(20);
  expect(heard).toEqual([["linked 0", "answer 0"], ["hello"], []]);
});

it("a client that leaves before any answer is heard by every owner", async () => {
  const name = "channel-port-leaves";
  const heard: unknown[] = [];
  for (const id of ["first", "second"])
    new ChannelPort(open(name), id).onmessage = (event) => {
      heard.push(id, event.data);
    };
  new ChannelPort(open(name)).postMessage("bye");
  await until(() => heard.length === 4);
  expect(heard).toEqual(["first", "bye", "second", "bye"]);
});
