/**
 * TypeScript resolves every documented 1.0 package entry from the installed tarballs. This file is
 * deliberately not imported by the runtime smoke: optional extension entries should be checked
 * without making an ordinary browser application download them.
 */
import type * as Core from "@minnowdb/core";
import type * as Broker from "@minnowdb/core/broker";
import type * as Client from "@minnowdb/core/client";
import type * as Json from "@minnowdb/core/json";
import type * as Live from "@minnowdb/core/live";
import type * as Query from "@minnowdb/core/query";
import type * as Schema from "@minnowdb/core/schema";
import type * as SchemaWire from "@minnowdb/core/schema-wire";
import type * as Snapshots from "@minnowdb/core/snapshots";
import type * as StorageAuto from "@minnowdb/core/storage/auto";
import type * as StorageContracts from "@minnowdb/core/storage/contracts";
import type * as IndexedDb from "@minnowdb/core/storage/indexeddb";
import type * as Memory from "@minnowdb/core/storage/memory";
import type * as Opfs from "@minnowdb/core/storage/opfs";
import type * as WorkerAuto from "@minnowdb/core/worker/auto";
import type * as WorkerIndexedDb from "@minnowdb/core/worker/indexeddb";
import type * as WorkerMemory from "@minnowdb/core/worker/memory";
import type * as WorkerOpfs from "@minnowdb/core/worker/opfs";
import type * as Devtools from "@minnowdb/devtools";
import type * as Export from "@minnowdb/export";
import type * as Kysely from "@minnowdb/kysely";
import type * as KyselyHelpers from "@minnowdb/kysely/helpers";
import type * as ReactAdapter from "@minnowdb/react";
import postgresFeatureProfile from "@minnowdb/core/postgres-feature-profile.json" with { type: "json" };
import corePackage from "@minnowdb/core/package.json" with { type: "json" };
import sqlFeatureMatrix from "@minnowdb/core/sql-feature-matrix.json" with { type: "json" };

export type InstalledPublicApis = readonly [
  typeof Core,
  typeof Broker,
  typeof Client,
  typeof Json,
  typeof Live,
  typeof Query,
  typeof Schema,
  typeof SchemaWire,
  typeof Snapshots,
  typeof StorageAuto,
  typeof StorageContracts,
  typeof IndexedDb,
  typeof Memory,
  typeof Opfs,
  typeof WorkerAuto,
  typeof WorkerIndexedDb,
  typeof WorkerMemory,
  typeof WorkerOpfs,
  typeof Devtools,
  typeof Export,
  typeof Kysely,
  typeof KyselyHelpers,
  typeof ReactAdapter,
];

export type InstalledPublicJson = readonly [
  typeof postgresFeatureProfile,
  typeof corePackage,
  typeof sqlFeatureMatrix,
];
