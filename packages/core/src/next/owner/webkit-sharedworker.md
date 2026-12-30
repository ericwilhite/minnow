# WebKit 26.6 replaces a SharedWorker when the page that created it closes

Observed on Playwright's Linux WebKit build 2359 (WebKit 26.6). Not yet confirmed in Safari on
macOS; report it upstream once it is.

## What happens

On a cross-origin-isolated page (`Cross-Origin-Opener-Policy: same-origin` and
`Cross-Origin-Embedder-Policy: require-corp`), when the page that first created a SharedWorker
closes while another page still has a port to it:

- WebKit starts a new SharedWorker instance. Its global state is empty.
- The surviving pages' existing `MessagePort`s are reattached to the new instance: `onconnect`
  fires again for each, and the ports keep working.
- Messages a page posts during the switch are dropped without any error.

Without cross-origin isolation, and in WebKit 26.5 (build 2336), Chromium and Firefox, the
instance survives and nothing is lost.

## Measured

A bare page pair (no Minnow code), page B posting a ping to the SharedWorker every 20 ms while
page A closes, WebKit 2359 driven by Playwright 1.63:

| Run | Pings lost (of 40) | New instance after the close began |
| --- | ------------------ | ---------------------------------- |
| 1   | 4                  | ~210 ms                            |
| 2   | 6                  | ~270 ms                            |
| 3   | 14                 | ~440 ms                            |
| 4   | 5                  | ~240 ms                            |

Every run got a new instance (connection count back to 1, age reset). The same script without the
isolation headers, and on 2336, Chromium and Firefox, lost none.

## What it broke here

The broker (`broker.ts`) is that SharedWorker. When the owner's tab closed, the surviving tab
saw the host lock free at once and asked the broker for an owner. The question went out during
the switch and was dropped, and the connector waited for its answer forever (`connecting`, no
lock held or requested). A live owner in another tab would also have lost its registration, so
new tabs would get `unreachable` until it registered again.

The fix is in election.ts "Reaching the owner": bounded, retried broker requests with a request
id the broker answers once, and an instance id that makes owners register again and clients ask
again.

## Second quirk: reattached port drop and `.close()` main-thread freeze

When two tabs survive the creator tab's close (without COOP/COEP too) and WebKit replaces the
SharedWorker:

- One surviving tab's reattached `SharedWorker.port` can deliver the new `instance` announcement
  and then silently drop subsequent outbound `postMessage` calls until the page opens a fresh
  `SharedWorker`.
- Calling `MessagePort.close()` on that retired `SharedWorker.port` while the same document holds
  the newer `SharedWorker.port` corrupts WebKit's per-document SharedWorker state so that the next
  SharedWorker replacement (closing the second owner tab) permanently freezes the surviving tab's
  main thread (run loop idle, timers and JS evaluation dead).

`OwnerConnector` (`connector.ts`) handles both: when a broker `instance` id changes on the active
port while asks are in flight, it rotates immediately to `#freshBrokerPort()`, and retires old
broker ports by clearing `onmessage = null` instead of calling `.close()`.

## What a page cannot work around

Closing the tab that opened the SharedWorker first can also take the other tabs with it:

- **Frozen.** If the worker files are served with `Cache-Control: immutable`, the main thread of
  every other tab stops for good. WebKit 2336 on macOS: 3 of 3 runs with three tabs, also on pages
  without the isolation headers; 0 of 3 with `no-store`, and 0 of 3 without a SharedWorker.
- **Started again.** If the closing tab still has a request open (analytics on `pagehide`), WebKit
  ends the page processes of the other tabs, and their pages load again. Build 2336; fixed by
  WebKit commit 900818e2cd.

So `connectClient` uses no broker in WebKit (`sharedWorkerHarmful`, election.ts), and tabs reach the
owner over a BroadcastChannel. That was no slower there: 1 ms for a point query and 18-32 ms for
200,000 rows either way, and a waiting tab had the next owner after 0.5 s instead of 1.0 s. The
handling above stays for a page that wires `OwnerConnector` to a broker itself, and for tests.

## Repro

Minimal steps to reproduce without Minnow:

1. Serve two pages and a SharedWorker script (`type: "module"`) from one origin with the two
   isolation headers above.
2. In the SharedWorker, answer every message with the number of connections it has seen and its
   age.
3. Open page A, then page B. Both connect (`new SharedWorker(url, { name })`) and ping it once.
4. From page B, post a ping every 20 ms. Close page A 100 ms in.
5. Count the pings that got no answer, and compare connection count and age before and after.
