/**
 * Backfill script: read redfin_updated_listings, embed the description field via Vertex AI,
 * and upsert into redfin_updated_listings_embeddings. Run with: npm run backfill:ts
 *
 * Requires: DATABASE_URL, GOOGLE_CLOUD_PROJECT, GOOGLE_APPLICATION_CREDENTIALS (path to service account JSON).
 *
 * Optional env:
 *   SKIP_EXISTING=true     — skip listings that already have an embedding row (default: true)
 *   RECONNECT_EVERY=25     — reconnect to Postgres every N batches (default: 25)
 */
import "dotenv/config";
import { existsSync } from "fs";
import { resolve } from "path";
import { and, eq, gt, notExists, sql } from "drizzle-orm";
import type { NodePgDatabase } from "drizzle-orm/node-postgres";
import { redfinUpdatedListingEmbeddings, redfinUpdatedListings } from "./db/schema.js";
import { DbSession } from "./db/session.js";
import { getEmbedding } from "./embedding.js";

const BATCH_SIZE = 50;
const CONCURRENCY = 10;
const EMBEDDING_DIMENSIONS = 768;
const DEFAULT_RECONNECT_EVERY = 25;

const skipExisting = process.env.SKIP_EXISTING !== "false";
const reconnectEvery = Math.max(
  1,
  parseInt(process.env.RECONNECT_EVERY ?? String(DEFAULT_RECONNECT_EVERY), 10) || DEFAULT_RECONNECT_EVERY
);

function buildDescriptionText(description: string | null | undefined): string {
  return description?.trim() ?? "";
}

function listingHasNoEmbedding(db: NodePgDatabase) {
  return notExists(
    db
      .select({ listingId: redfinUpdatedListingEmbeddings.listingId })
      .from(redfinUpdatedListingEmbeddings)
      .where(eq(redfinUpdatedListingEmbeddings.listingId, redfinUpdatedListings.id))
  );
}

async function countListings(session: DbSession): Promise<number> {
  const [{ count }] = await session.withRetry((db) => {
    const base = db.select({ count: sql<number>`count(*)::int` }).from(redfinUpdatedListings);
    if (skipExisting) {
      return base.where(listingHasNoEmbedding(db));
    }
    return base;
  });
  return Number(count) || 0;
}

async function fetchBatch(session: DbSession, afterId: number) {
  return session.withRetry((db) => {
    const conditions = [gt(redfinUpdatedListings.id, afterId)];
    if (skipExisting) {
      conditions.push(listingHasNoEmbedding(db));
    }
    return db
      .select({ id: redfinUpdatedListings.id, description: redfinUpdatedListings.description })
      .from(redfinUpdatedListings)
      .where(and(...conditions))
      .orderBy(redfinUpdatedListings.id)
      .limit(BATCH_SIZE);
  });
}

async function upsertEmbedding(session: DbSession, listingId: number, embedding: number[]) {
  await session.withRetry((db) =>
    db
      .insert(redfinUpdatedListingEmbeddings)
      .values({ listingId, embedding })
      .onConflictDoUpdate({
        target: redfinUpdatedListingEmbeddings.listingId,
        set: { embedding, updatedAt: sql`now()` },
      })
  );
}

async function main() {
  const databaseUrl = process.env.DATABASE_URL;
  if (!databaseUrl) {
    console.error("Missing DATABASE_URL in .env");
    process.exit(1);
  }

  const keyPath = process.env.GOOGLE_APPLICATION_CREDENTIALS;
  if (!keyPath || !keyPath.trim()) {
    console.error("Missing GOOGLE_APPLICATION_CREDENTIALS in .env");
    console.error("Add a line: GOOGLE_APPLICATION_CREDENTIALS=C:\\path\\to\\your-service-account-key.json");
    process.exit(1);
  }
  const absolutePath = resolve(keyPath.trim());
  if (!existsSync(absolutePath)) {
    console.error("Service account key file not found:", absolutePath);
    console.error("Set GOOGLE_APPLICATION_CREDENTIALS in .env to the full path of your JSON key file.");
    process.exit(1);
  }
  process.env.GOOGLE_APPLICATION_CREDENTIALS = absolutePath;

  if (!process.env.GOOGLE_CLOUD_PROJECT) {
    console.error("Missing GOOGLE_CLOUD_PROJECT in .env");
    process.exit(1);
  }

  const session = new DbSession(databaseUrl);
  await session.connect();

  try {
    await getEmbedding("test");
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    if (msg.includes("Could not load the default credentials") || msg.includes("default credentials")) {
      console.error("Vertex AI credentials not found. Do one of:");
      console.error("  1. Run: gcloud auth application-default login");
      console.error("  2. Or set GOOGLE_APPLICATION_CREDENTIALS to your service account JSON path in .env");
      console.error("See: https://cloud.google.com/docs/authentication/getting-started");
      process.exit(1);
    }
    throw err;
  }

  const totalRemaining = await countListings(session);
  let lastId = 0;
  let batchesSinceReconnect = 0;
  let totalProcessed = 0;
  let totalSkippedEmpty = 0;
  let totalUpserted = 0;
  let totalFailed = 0;

  console.log(
    `Starting backfill: redfin_updated_listings -> redfin_updated_listings_embeddings (Vertex AI, 768d). ` +
      `Remaining: ${totalRemaining}. Concurrency: ${CONCURRENCY}. ` +
      `Skip existing: ${skipExisting}. Reconnect every ${reconnectEvery} batches.`
  );

  while (true) {
    if (batchesSinceReconnect >= reconnectEvery) {
      await session.reconnect();
      batchesSinceReconnect = 0;
    }

    const batch = await fetchBatch(session, lastId);
    if (batch.length === 0) break;

    const rowsToEmbed = batch.filter((row) => buildDescriptionText(row.description).length > 0);
    totalSkippedEmpty += batch.length - rowsToEmbed.length;

    for (let i = 0; i < rowsToEmbed.length; i += CONCURRENCY) {
      const chunk = rowsToEmbed.slice(i, i + CONCURRENCY);
      const results = await Promise.all(
        chunk.map(async (row) => {
          const text = buildDescriptionText(row.description)!;
          try {
            const embedding = await getEmbedding(text);
            if (!embedding || embedding.length !== EMBEDDING_DIMENSIONS) {
              console.warn(`Wrong embedding length for listing ${row.id}, skipping.`);
              return "failed" as const;
            }
            await upsertEmbedding(session, row.id, embedding);
            return "upserted" as const;
          } catch (err) {
            console.warn(`Failed listing ${row.id}:`, err);
            return "failed" as const;
          }
        })
      );
      totalUpserted += results.filter((r) => r === "upserted").length;
      totalFailed += results.filter((r) => r === "failed").length;
    }

    lastId = batch[batch.length - 1]!.id;
    totalProcessed += batch.length;
    batchesSinceReconnect += 1;

    const percent =
      totalRemaining > 0 ? ((totalProcessed / totalRemaining) * 100).toFixed(1) : "100.0";
    console.log(
      `Batch through id ${lastId} — processed ${totalProcessed} in loop ` +
        `(${percent}% of ${totalRemaining} remaining at start) ` +
        `(upserted: ${totalUpserted}, empty description: ${totalSkippedEmpty}, failed: ${totalFailed}).`
    );

    if (batch.length < BATCH_SIZE) break;
  }

  console.log("Backfill done.", {
    totalProcessed,
    totalUpserted,
    totalSkippedEmpty,
    totalFailed,
    lastId,
  });
  await session.disconnect();
}

main().catch(async (err) => {
  console.error(err);
  process.exit(1);
});
