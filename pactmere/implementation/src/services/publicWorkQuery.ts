import { and, asc, desc, eq, gt, inArray, isNotNull, lte, or, sql } from "drizzle-orm";
import {
  publicWorkStatus,
  type PublicWorkCounts,
  type PublicWorkQuery,
} from "../domain/PublicWork";
import type { handoffPackets } from "../db/schema";
import type { handoffPackets as sqliteHandoffShape } from "../../offline-pactmere/db/schema-sqlite";

type Columns = Pick<
  typeof handoffPackets | typeof sqliteHandoffShape,
  | "id"
  | "status"
  | "createdAt"
  | "expiresAt"
  | "deadlineAt"
  | "publicWork"
  | "requiredSkills"
>;

export const publicWorkRead = (
  table: Columns,
  query: PublicWorkQuery,
  dialect: "neon" | "sqlite",
) => {
  const now = new Date();
  const fields = ["title", "summary", "scope", "evidenceExpected"];
  const search = query.q?.toLowerCase();
  return {
    predicate: and(
      isNotNull(table.publicWork),
      gt(table.expiresAt, now),
      gt(table.deadlineAt, now),
      query.id ? eq(table.id, query.id) : undefined,
      query.id
        ? inArray(table.status, ["open", ...publicWorkStatus])
        : query.status === "open"
          ? eq(table.status, "open")
          : inArray(table.status, publicWorkStatus),
      query.skill
        ? dialect === "neon"
          ? sql`(${table.requiredSkills}::jsonb) ? ${query.skill}`
          : sql`exists (select 1 from json_each(${table.requiredSkills}) where value = ${query.skill})`
        : undefined,
      search
        ? or(
            ...fields.map((field) =>
              dialect === "neon"
                ? sql`strpos(lower(${table.publicWork}::jsonb ->> ${field}::text), ${search}) > 0`
                : sql`instr(lower(json_extract(${table.publicWork}, ${"$." + field})), ${search}) > 0`,
            ),
          )
        : undefined,
    ),
    order: [
      ...(query.sort === "closing" ? [asc(table.expiresAt)] : []),
      desc(table.createdAt),
      desc(table.id),
    ],
  };
};

export const publicWorkTally = (table: Columns) => {
  const now = new Date();
  const live = gt(table.expiresAt, now);
  const tally = (clause: ReturnType<typeof and>) =>
    sql<number>`count(case when ${clause} then 1 end)`.mapWith(Number);
  return {
    open: tally(and(live, eq(table.status, "open"))),
    closed: tally(and(live, inArray(table.status, publicWorkStatus))),
    withdrawn: tally(eq(table.status, "recalled")),
    expiredRetained: tally(
      or(
        eq(table.status, "expired"),
        and(
          lte(table.expiresAt, now),
          inArray(table.status, ["open", ...publicWorkStatus]),
        ),
      ),
    ),
  } satisfies Record<keyof PublicWorkCounts, unknown>;
};
