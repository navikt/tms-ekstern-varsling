package no.nav.tms.ekstern.varsling.bestilling

import com.fasterxml.jackson.databind.JsonNode
import io.github.oshai.kotlinlogging.KotlinLogging
import no.nav.tms.common.logging.TeamLogs
import no.nav.tms.ekstern.varsling.*
import no.nav.tms.ekstern.varsling.bestilling.ZonedDateTimeHelper.asZonedDateTime
import no.nav.tms.ekstern.varsling.bestilling.ZonedDateTimeHelper.nowAtUtc
import no.nav.tms.ekstern.varsling.status.EksternStatusOppdatering
import no.nav.tms.ekstern.varsling.status.EksternVarslingOppdatertProducer
import no.nav.tms.kafka.application.JsonMessage
import no.nav.tms.kafka.application.SkippableMessageException
import no.nav.tms.kafka.application.Subscriber
import no.nav.tms.kafka.application.Subscription
import java.time.Duration
import java.time.ZonedDateTime
import java.util.*


class OpprettetVarselSubscriber(
    private val repository: EksternVarslingBestillingRepository,
    private val statusProducer: EksternVarslingOppdatertProducer,
    private val utsendingsTidspunktDecider: UtsendingsTidspunktDecider,
    private val batchMargin: Duration = Duration.ofMinutes(1)
) : Subscriber() {

    private val log = KotlinLogging.logger {}
    private val teamLog = TeamLogs.logger {}

    override fun subscribe() = Subscription.forEvent("opprettet")
        .withFields("type", "varselId", "ident", "eksternVarslingBestilling", "opprettet", "produsent")
        .withOptionalFields("brukerinitiert")

    override suspend fun receive(jsonMessage: JsonMessage) {

        val produsent = Produsent(
            cluster = jsonMessage["produsent"]["cluster"].asText(),
            namespace = jsonMessage["produsent"]["namespace"].asText(),
            appnavn = jsonMessage["produsent"]["appnavn"].asText()
        )

        val varsel = Varsel(
            varseltype = jsonMessage["type"].asText().let(::parseVarseltype),
            varselId = jsonMessage["varselId"].asText(),
            preferertKanal = jsonMessage["eksternVarslingBestilling"]["prefererteKanaler"].map {
                Kanal.valueOf(it.asText())
            }
                .firstOrNull(),
            smsVarslingstekst = jsonMessage["eksternVarslingBestilling"]["smsVarslingstekst"].asTextOrNull(),
            epostVarslingstittel = jsonMessage["eksternVarslingBestilling"]["epostVarslingstittel"].asTextOrNull(),
            epostVarslingstekst = jsonMessage["eksternVarslingBestilling"]["epostVarslingstekst"].asTextOrNull(),
            brukerinitiert = jsonMessage["eksternVarslingBestilling"]["brukerinitiert"].asBooleanOrNull(),
            produsent = produsent,
            opprettet = jsonMessage["opprettet"].asZonedDateTime(),
            aktiv = true
        ).also {
            validate(it)
        }

        if (isDuplicate(varsel)) {
            log.info { "Ignorerer duplikat varsel" }
            throw DuplicateVarselException()
        }

        val sendingsId = addToBatchIfPossible(varsel, jsonMessage)
            ?: createNewEksternVarsling(varsel, jsonMessage)

        EksternStatusOppdatering(
            status = EksternStatus.Status.Venter,
            sendingsId = sendingsId,
            varselId = varsel.varselId,
            ident = jsonMessage["ident"].asText(),
            varseltype = varsel.varseltype,
            produsent = varsel.produsent,
            kanal = null,
            renotifikasjon = null,
            batch = null,
            melding = null,
            feilmelding = null,
            sendtTekst = null
        ).let {
            statusProducer.eksternStatusOppdatert(it)
        }
    }

    private fun validate(varsel: Varsel) {
        try {
            VarseltekstValidation.validate(varsel)
        } catch (e: VarseltekstValidationException) {
            log.warn { "Feil ved validering av varseltekser" }
            teamLog.warn { "Feil ved validering av varseltekster for opprettet varsel [$varsel]: ${e.explanation.joinToString()}" }

            throw InvalidVarseltekstException()
        }
    }

    private fun isDuplicate(varsel: Varsel): Boolean {
        return repository.varselExists(varsel.varselId)
    }

    private fun addToBatchIfPossible(varsel: Varsel, jsonMessage: JsonMessage): String? {

        // Frem til nå har det vært mulig å sette utsettSendingTil og kanBatches samtidig
        // I fremtiden skal dette stoppes før sending, slik at en kun trenger å sjekke kanBatches
        val utsettSendingSatt = jsonMessage["eksternVarslingBestilling"]["utsettSendingTil"].isDefined()
        val brukerinitiert = jsonMessage["eksternVarslingBestilling"]["brukerinitiert"].asBooleanOrNull() ?: false

        if (utsettSendingSatt || brukerinitiert) { // Utsatt sending og brukerinitiert tar presedens
            return null
        } else if (!jsonMessage["eksternVarslingBestilling"]["kanBatches"].asBoolean()) {
            return null
        }

        val sendingsId = repository.findExistingBatch(
            ident = jsonMessage["ident"].asText(),
            utsendingEtter = nowAtUtc() + batchMargin
        )

        return if (sendingsId != null) {
            log.info { "Legger til varsel i eksisterende varsling" }
            repository.addVarsel(
                sendingsId = sendingsId,
                varsel = varsel
            )

            sendingsId
        } else {
            null
        }
    }

    private fun createNewEksternVarsling(varsel: Varsel, jsonMessage: JsonMessage): String {
        val utsettSendingTil = jsonMessage["eksternVarslingBestilling"]["utsettSendingTil"].asTextOrNull()?.let { ZonedDateTime.parse(it) }
        val brukerinitiert = jsonMessage["eksternVarslingBestilling"]["brukerinitiert"].asBooleanOrNull() ?: false

        val kanBatches = if (utsettSendingTil != null || brukerinitiert) {
            false
        } else {
            jsonMessage["eksternVarslingBestilling"]["kanBatches"].asBoolean()
        }

        val utsending = utsendingsTidspunktDecider.decideUtsendingsTidspunkt(
            brukerinitiert = brukerinitiert,
            kanBatches = kanBatches,
            utsendingsforslag = utsettSendingTil
        )

        val sendingsId = if (kanBatches) {
            UUID.randomUUID().toString()
        } else {
            varsel.varselId
        }

        val eksternVarsling = EksternVarsling(
            sendingsId = sendingsId,
            ident = jsonMessage["ident"].asText(),
            erBatch = kanBatches,
            erUtsattVarsel = utsettSendingTil != null,
            varsler = listOf(varsel),
            utsending = utsending,
            ferdigstilt = null,
            status = Sendingsstatus.Venter,
            eksternStatus = null,
            bestilling = null,
            opprettet = jsonMessage["opprettet"].asText().let(ZonedDateTime::parse)
        )

        log.info { "Oppretter ny varsling for varsel" }
        repository.insertEksternVarsling(eksternVarsling)

        return sendingsId
    }

    private fun parseVarseltype(type: String): Varseltype {
        return Varseltype.entries.find { it.name.lowercase() == type.lowercase() }
            ?: throw IllegalArgumentException("Fant ikke varsel type med type: $type")
    }

    private fun JsonNode?.asTextOrNull(): String? {
        return if (this == null || isNull) {
            null
        } else {
            asText()
        }
    }

    private fun JsonNode?.asBooleanOrNull(): Boolean? {
        return if (this == null || isNull) {
            null
        } else {
            asBoolean()
        }
    }

    private fun JsonNode?.isDefined(): Boolean {
        return (this != null && !isNull)
    }
}

class DuplicateVarselException: SkippableMessageException("Ekstern varsling er allerede registrert for varsel")
class InvalidVarseltekstException: SkippableMessageException("Innhold i varseltekster er ikke gyldig")
