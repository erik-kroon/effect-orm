import * as Db from "@maple-dev/effect-orm/database"
import { Context, Deferred, Effect, Layer, Redacted } from "effect"
import { SqlClient } from "effect/sql"
const { ENGINE, TAG } = process.env
const pg = ENGINE === "postgres"
const T = await import(pg ? "@maple-dev/effect-orm/postgres" : "@maple-dev/effect-orm/mysql")
const url = Redacted.make(process.env[pg ? "PG_URL" : "MYSQL_URL"])
const layer = pg ? (await import("@effect/sql-pg")).PgClient.layer({ url }) : (await import("@effect/sql-mysql2")).MysqlClient.layer({ url })
const text = pg ? T.text : T.varchar(100)
const Notes = T.table("notes", { external: true, columns: { org: text, body: text }, tenantColumn: "org" })
const byBody = Db.findAllBy(T.from(Notes).select("org", "body"), { key: "body" })
const N = 500
const program = Effect.gen(function* () {
  const client = yield* Layer.build(layer)
  const sql = Context.get(client, SqlClient.SqlClient)
  const db = Db.fromSqlClient(sql, { dialect: pg ? T.postgresDialect : T.mysqlDialect })
  const open = {
    "sql.withTransaction": (body) => sql.withTransaction(body),
    "db.transaction": (body) => db.transaction(body),
    "savepoint in sql.withTransaction": (body) => sql.withTransaction(sql.withTransaction(body)),
    "db.transaction in sql.withTransaction": (body) => sql.withTransaction(db.transaction(body)),
  }
  // Each side holds its transaction open until both have looked up, so only its own rows are visible to it.
  const request = (tx, org, body, mine, other) => tx(Effect.gen(function* () {
    if (pg) yield* sql`SELECT set_config('app.org', ${org}, true)`
    yield* sql`INSERT INTO notes VALUES (${org}, ${body})`
    const rows = yield* byBody(body)
    yield* Deferred.succeed(mine, undefined)
    yield* Deferred.await(other)
    return rows.map((row) => row.org).join("+")
  }))
  const lookOnly = (body, mine, other) => Effect.gen(function* () {
    const rows = yield* byBody(body)
    yield* Deferred.succeed(mine, undefined); yield* Deferred.await(other)
    return rows.map((row) => row.org).join("+")
  })
  for (const [name, tx] of Object.entries(open)) for (const withClient of [false, true]) for (const pair of ["two transactions", "one beside none"]) {
    const tally = {}
    for (let i = 0; i < N; i++) {
      const body = `${TAG} ${name} ${withClient} ${pair} ${i}`
      const [x, y] = [yield* Deferred.make(), yield* Deferred.make()]
      const second = pair === "two transactions" ? request(tx, "B", body, y, x) : Effect.andThen(Effect.sleep(`${i % 4} millis`), lookOnly(body, y, x))
      let both = Effect.all([request(tx, "A", body, x, y), second], { concurrency: 2 }).pipe(Effect.timeout("20 seconds"), Effect.provideService(Db.Database, db))
      if (withClient) both = Effect.provideService(both, SqlClient.SqlClient, sql)
      const [a, b] = yield* both
      const ok = a === "A" && b === (pair === "two transactions" ? "B" : "")
      const seen = ok ? "ok" : `WRONG first saw [${a}], second saw [${b}]`
      tally[seen] = (tally[seen] ?? 0) + 1
    }
    console.log("REPRO", TAG, ENGINE, "|", name, "|", withClient ? "client in context" : "no client in context", "|", pair, "|", JSON.stringify(tally))
  }
})
await Effect.runPromise(Effect.scoped(program))
