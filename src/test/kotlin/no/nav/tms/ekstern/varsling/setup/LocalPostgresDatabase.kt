package no.nav.tms.ekstern.varsling.setup

import com.zaxxer.hikari.HikariDataSource
import kotliquery.queryOf
import no.nav.tms.common.postgres.Postgres
import no.nav.tms.common.postgres.PostgresDatabase
import org.flywaydb.core.Flyway
import org.testcontainers.postgresql.PostgreSQLContainer

object LocalPostgresDatabase {

    private val container = PostgreSQLContainer("postgres:18")
        .apply { start() }

    private val database: PostgresDatabase by lazy {
        Postgres.connectToContainer(container).also {
            migrate(it.dataSource, expectedMigrations = 13)
        }
    }


    fun getCleanInstance(): PostgresDatabase {
        resetInstance()
        return database
    }

    fun resetInstance() {
        database.update { queryOf("delete from varsel") }
        database.update { queryOf("delete from ekstern_varsling") }
        database.update { queryOf("delete from status_oppdatert_record_queue") }
        database.update { queryOf("delete from doknot_stopp_record_queue") }
        database.update { queryOf("delete from ekstern_varsling_arkiv") }
    }

    private fun migrate(dataSource: HikariDataSource, expectedMigrations: Int) {
        Flyway.configure()
            .connectRetries(3)
            .dataSource(dataSource)
            .load()
            .migrate()
            .let { assert(it.migrationsExecuted == expectedMigrations) }
    }
}
