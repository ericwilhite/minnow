/** The rebuild's port broker, shared by same-page clients and by tabs at this origin. */
import { serveBroker } from "../../../packages/core/src/next/owner/broker.ts";

serveBroker(self as unknown as Parameters<typeof serveBroker>[0], navigator.locks);
