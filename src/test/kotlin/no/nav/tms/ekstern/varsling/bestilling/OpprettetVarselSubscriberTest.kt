package no.nav.tms.ekstern.varsling.bestilling

import io.kotest.matchers.date.shouldBeAfter
import io.kotest.matchers.date.shouldBeBetween
import io.kotest.matchers.nulls.shouldNotBeNull
import io.kotest.matchers.shouldBe
import io.kotest.matchers.shouldNotBe
import io.mockk.every
import io.mockk.mockkObject
import io.mockk.unmockkObject
import kotliquery.queryOf
import no.nav.tms.ekstern.varsling.Kanal
import no.nav.tms.ekstern.varsling.Produsent
import no.nav.tms.ekstern.varsling.Sendingsstatus
import no.nav.tms.ekstern.varsling.Varseltype
import no.nav.tms.ekstern.varsling.common.defaultObjectMapper
import no.nav.tms.ekstern.varsling.recordqueue.StatusOppdatertQueueRepository
import no.nav.tms.ekstern.varsling.setup.LocalPostgresDatabase
import no.nav.tms.ekstern.varsling.status.EksternVarslingOppdatertProducer
import no.nav.tms.kafka.application.MessageBroadcaster
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.time.LocalDate
import java.time.LocalTime
import java.time.ZoneId
import java.time.ZonedDateTime
import java.util.*

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OpprettetVarselSubscriberTest {
    private val database = LocalPostgresDatabase.getCleanInstance()
    private val testFnr = "12345678910"

    private val queueRepository = StatusOppdatertQueueRepository(database)
    private val statusProducer = EksternVarslingOppdatertProducer(queueRepository)

    private val sendingTidssone = ZoneId.of("Europe/Oslo")
    private val utsendingStart = localTime("08:00")
    private val utsendingSlutt = localTime("18:00")

    private val innenforVindu = zonedTime("12:00")
    private val utenforVindu = zonedTime("20:00")

    private val tidspunktDecider = UtsendingsTidspunktDecider(
        utsendingStart = utsendingStart,
        utsendingSlutt = utsendingSlutt,
        sendingstidssone = sendingTidssone,
        utsendingsmarginMinutes = 15L,
        batchDelayMinutes = 60
    )

    private val repository = EksternVarslingBestillingRepository(database)

    private val broadcaster = MessageBroadcaster(
        OpprettetVarselSubscriber(repository, statusProducer, tidspunktDecider),
        enableTracking = true
    )

    @AfterEach
    fun cleanup() {
        LocalPostgresDatabase.resetInstance()
        broadcaster.clearHistory()
        unmockkObject(VarseltekstValidation)
        unmockkObject(ZonedDateTimeHelper)
        unmockkObject(LocalTimeHelper)
    }

    @Test
    fun `plukker opp varselOpprettet-event og oppretter varsling i kø`() {

        val varselId = UUID.randomUUID().toString()
        val varselOpprettet = innenforVindu.minusMinutes(1)
        val mockedNow = setMockedNow(innenforVindu)

        val produsent = Produsent(
            "dev",
            "min-side",
            "test-app"
        )

        varselOpprettetEvent(
            varselId = varselId,
            ident = testFnr,
            type = "Oppgave",
            prefererteKanaler = listOf(Kanal.SMS),
            smsVarslingstekst = "SMS-tekst",
            epostVarslingstittel = "Epost-tittel",
            epostVarslingstekst = "Epost-tekst",
            brukerinitiert = true,
            opprettet = varselOpprettet,
            kanBatches = false,
            utsettSendingTil = null,
            produsent = produsent
        ).let(broadcaster::broadcastJson)

        val sending = repository.findSendingForVarsel(varselId)

        sending.shouldNotBeNull()

        sending.ident shouldBe testFnr
        sending.status shouldBe Sendingsstatus.Venter
        sending.eksternStatus shouldBe null
        sending.erBatch shouldBe false
        sending.erUtsattVarsel shouldBe false
        sending.bestilling shouldBe null
        sending.utsending shouldBe null
        sending.ferdigstilt shouldBe null
        sending.opprettet shouldBeSameInstantAs mockedNow

        sending.varsler.size shouldBe 1
        sending.varsler.first().let { varsel ->
            varsel.varselId shouldBe varselId
            varsel.varseltype shouldBe Varseltype.Oppgave
            varsel.preferertKanal shouldBe Kanal.SMS
            varsel.smsVarslingstekst shouldBe "SMS-tekst"
            varsel.epostVarslingstittel shouldBe "Epost-tittel"
            varsel.epostVarslingstekst shouldBe "Epost-tekst"
            varsel.brukerinitiert shouldBe true
            varsel.produsent shouldBe produsent
            varsel.aktiv shouldBe true
            varsel.opprettet shouldBeSameInstantAs varselOpprettet
            varsel.inaktivert shouldBe null
        }
    }

    @Test
    fun `plukker opp opprettet varsel og legger til status venter`() {

        broadcaster.broadcastJson(varselOpprettetEvent(varselId = UUID.randomUUID().toString(), ident = testFnr))
        broadcaster.broadcastJson(varselOpprettetEvent(varselId = UUID.randomUUID().toString(), ident = testFnr))
        broadcaster.broadcastJson(varselOpprettetEvent(varselId = UUID.randomUUID().toString(), ident = testFnr))
        broadcaster.broadcastJson(varselOpprettetEvent(varselId = UUID.randomUUID().toString(), ident = testFnr))
        broadcaster.broadcastJson(varselOpprettetEvent(varselId = UUID.randomUUID().toString(), ident = testFnr))

        database.singleOrNull {
            queryOf(
                "select count(*) filter(where status = :status) as antall from ekstern_varsling",
                mapOf("status" to Sendingsstatus.Venter.name)
            )
                .map { it.int("antall") }
        } shouldBe 5

        queueRepository.statusOppdatertQueueSize() shouldBe 5
    }


    @Test
    fun `Ignorer varsel uten ekstern varsling`(){

        broadcaster.broadcastJson(varselOpprettetEvent(varselId = UUID.randomUUID().toString(), ident = testFnr))
        broadcaster.broadcastJson(varselOpprettetEvent(varselId = UUID.randomUUID().toString(), ident = testFnr))
        broadcaster.broadcastJson(varselOpprettetEventUtenEksternVarsling(id = UUID.randomUUID().toString(), ident = testFnr))
        broadcaster.broadcastJson(varselOpprettetEventUtenEksternVarsling(id = UUID.randomUUID().toString(), ident = testFnr))
        broadcaster.broadcastJson(varselOpprettetEventUtenEksternVarsling(id = UUID.randomUUID().toString(), ident = testFnr))

        broadcaster.history().collectAggregate(OpprettetVarselSubscriber::class).let {
            it.shouldNotBeNull()
            it.accepted shouldBe 2
            it.ignored shouldBe 3
        }

        database.singleOrNull {
            queryOf("select count(*) as antall from ekstern_varsling")
                .map { it.int("antall") }
        } shouldBe 2
    }

    @Test
    fun `legger status 'venter' i outbox-kø for sending til internt topic`() {
        val varselId = UUID.randomUUID().toString()

        broadcaster.broadcastJson(varselOpprettetEvent(varselId = varselId, ident = testFnr, type = "oppgave"))

        val objectMapper = defaultObjectMapper()

        queueRepository.peekStatusOppdatert(1)
            .first()
            .statusinnhold
            .let { objectMapper.readTree(it) }
            .let { event ->
                event["@event_name"].asText() shouldBe "eksternVarslingStatusOppdatert"
                event["status"].asText() shouldBe "venter"
                event["ident"].asText() shouldBe testFnr
                event["varseltype"].asText() shouldBe "oppgave"
            }
    }

    @Test
    fun `legger varsel som kan batches i eksisterende batch`() {

        broadcaster.broadcastJson(varselOpprettetEvent(varselId = UUID.randomUUID().toString(), ident = testFnr, kanBatches = true))
        broadcaster.broadcastJson(varselOpprettetEvent(varselId = UUID.randomUUID().toString(), ident = testFnr, kanBatches = false))
        broadcaster.broadcastJson(varselOpprettetEvent(varselId = UUID.randomUUID().toString(), ident = testFnr, kanBatches = false))
        broadcaster.broadcastJson(varselOpprettetEvent(varselId = UUID.randomUUID().toString(), ident = testFnr, kanBatches = true))
        broadcaster.broadcastJson(varselOpprettetEvent(varselId = UUID.randomUUID().toString(), ident = testFnr, kanBatches = true))
        broadcaster.broadcastJson(varselOpprettetEvent(varselId = UUID.randomUUID().toString(), ident = testFnr, kanBatches = true))
        broadcaster.broadcastJson(varselOpprettetEvent(varselId = UUID.randomUUID().toString(), ident = testFnr, kanBatches = true))


        database.singleOrNull {
            queryOf("select count(*) as antall from ekstern_varsling")
                .map { it.int("antall") }
        } shouldBe 3

        database.singleOrNull {
            queryOf("select count(*) as antall from ekstern_varsling as ev join varsel as v on ev.sendingsId = v.sendingsId where ev.erBatch")
                .map { it.int("antall") }
        } shouldBe 5

        val utsending = database.singleOrNull {
            queryOf("select utsending from ekstern_varsling where erBatch")
                .map { it.zonedDateTimeOrNull("utsending") }
        }

        utsending.shouldNotBeNull()
        utsending.shouldBeBetween(ZonedDateTimeHelper.nowAtUtc().plusMinutes(59), ZonedDateTimeHelper.nowAtUtc().plusMinutes(60))
    }

    @Test
    fun `hvis utsatt sending er satt ignoreres kanBatches-flagget`() {

        broadcaster.broadcastJson(varselOpprettetEvent(varselId = UUID.randomUUID().toString(), ident = testFnr, kanBatches = true, utsettSendingTil = ZonedDateTime.now().plusDays(1)))
        broadcaster.broadcastJson(varselOpprettetEvent(varselId = UUID.randomUUID().toString(), ident = testFnr, kanBatches = true))
        broadcaster.broadcastJson(varselOpprettetEvent(varselId = UUID.randomUUID().toString(), ident = testFnr, kanBatches = true))
        broadcaster.broadcastJson(varselOpprettetEvent(varselId = UUID.randomUUID().toString(), ident = testFnr, kanBatches = true, utsettSendingTil = ZonedDateTime.now().plusDays(1)))
        broadcaster.broadcastJson(varselOpprettetEvent(varselId = UUID.randomUUID().toString(), ident = testFnr, kanBatches = true))


        database.singleOrNull {
            queryOf("select count(*) as antall from ekstern_varsling")
                .map { it.int("antall") }
        } shouldBe 3

        database.singleOrNull {
            queryOf("select count(*) as antall from ekstern_varsling as ev join varsel as v on ev.sendingsId = v.sendingsId where ev.erBatch")
                .map { it.int("antall") }
        } shouldBe 3

        database.list {
            queryOf("select count(*) as antall from ekstern_varsling as ev join varsel as v on ev.sendingsId = v.sendingsId where not ev.erBatch group by ev.sendingsId")
                .map { it.int("antall") }
        }.all { it == 1 } shouldBe true
    }

    @Test
    fun `bruker dato i utsettSendingTil til å sette utsendingsdato på ekstern varsling`(){

        val utsettSendingTil = ZonedDateTimeHelper.nowAtUtc().plusDays(7)

        broadcaster.broadcastJson(varselOpprettetEvent(varselId = UUID.randomUUID().toString(), utsettSendingTil = utsettSendingTil,ident = testFnr))

        database.singleOrNull {
            queryOf("select utsending from ekstern_varsling where utsending is not null ")
                .map { it.zonedDateTime("utsending") }
        }?.toEpochSecond() shouldBe utsettSendingTil.toEpochSecond()
    }

    @Test
    fun `ignorerer duplikate varsler`() {
        val eventId = UUID.randomUUID().toString()

        broadcaster.broadcastJson(varselOpprettetEvent(varselId = eventId, ident = testFnr))
        broadcaster.broadcastJson(varselOpprettetEvent(varselId = eventId, ident = testFnr))

        broadcaster.history().findSkippedOutcome(OpprettetVarselSubscriber::class) {
            it["varselId"].asText() == eventId
        }.let {
            it.shouldNotBeNull()
            it.cause::class shouldBe DuplicateVarselException::class
        }

        database.singleOrNull {
            queryOf("select count(*) as antall from ekstern_varsling")
                .map { it.int("antall") }
        } shouldBe 1

        database.singleOrNull {
            queryOf("select count(*) as antall from ekstern_varsling as ev join varsel as v on ev.sendingsId = v.sendingsId")
                .map { it.int("antall") }
        } shouldBe 1
    }

    @Test
    fun `oppretter ny sendingsId hvis sending er batch`() {
        val varselId = UUID.randomUUID().toString()

        broadcaster.broadcastJson(varselOpprettetEvent(varselId = varselId, ident = testFnr, kanBatches = true))

        database.singleOrNull {
            queryOf(
                "select sendingsId from ekstern_varsling"
            )
            .map { it.string("sendingsId") }
        } shouldNotBe varselId
    }

    @Test
    fun `bruker varselId som sendingsId hvis sending ikke er batch`() {
        val varselId = UUID.randomUUID().toString()

        broadcaster.broadcastJson(varselOpprettetEvent(varselId = varselId, ident = testFnr, kanBatches = false))

        database.singleOrNull {
            queryOf(
                "select sendingsId from ekstern_varsling"
            )
                .map { it.string("sendingsId") }
        } shouldBe varselId
    }

    @Test
    fun `forkaster varsler dersom validation feiler`() {
        val varselId = UUID.randomUUID().toString()

        mockkObject(VarseltekstValidation)

        every {
            VarseltekstValidation.validate(any())
        } throws VarseltekstValidationException("Feil!")

        val feilendeVarsel = varselOpprettetEvent(varselId = varselId, ident = testFnr)

        broadcaster.broadcastJson(feilendeVarsel)

        broadcaster.history().findSkippedOutcome(OpprettetVarselSubscriber::class) {
            it["varselId"].asText() == varselId
        }.let {
            it.shouldNotBeNull()
            it.cause::class shouldBe InvalidVarseltekstException::class
        }
    }

    @Test
    fun `varsel mottatt innenfor utsendingsvindu videresendes umiddelbart`() {
        val varselId = UUID.randomUUID().toString()

        mockkObject(VarseltekstValidation)

        every {
            VarseltekstValidation.validate(any())
        } throws VarseltekstValidationException("Feil!")

        val feilendeVarsel = varselOpprettetEvent(varselId = varselId, ident = testFnr)

        broadcaster.broadcastJson(feilendeVarsel)

        broadcaster.history().findSkippedOutcome(OpprettetVarselSubscriber::class) {
            it["varselId"].asText() == varselId
        }.let {
            it.shouldNotBeNull()
            it.cause::class shouldBe InvalidVarseltekstException::class
        }
    }

    @Test
    fun `dersom varsel sendes innenfor utsendingsvindu er utsending umiddelbar`() {

        setMockedNow(innenforVindu)

        val varselId = UUID.randomUUID().toString()

        broadcaster.broadcastJson(varselOpprettetEvent(varselId = varselId, ident = testFnr))

        database.singleOrNull {
            queryOf(
                "select utsending from ekstern_varsling as ev join varsel as v on ev.sendingsId = v.sendingsId where v.varselid = :varselId",
                mapOf("varselId" to varselId)
            )
                .map { it.zonedDateTimeOrNull("utsending") }
        } shouldBe null
    }

    @Test
    fun `dersom varsel sendes utenfor utsendingsvindu er utsending satt til starten av neste vindu`() {

        val mockedNow = setMockedNow(utenforVindu)

        val varselId = UUID.randomUUID().toString()

        broadcaster.broadcastJson(varselOpprettetEvent(varselId = varselId, ident = testFnr))

        val utsending = database.singleOrNull {
            queryOf(
                "select utsending from ekstern_varsling as ev join varsel as v on ev.sendingsId = v.sendingsId where v.varselid = :varselId",
                mapOf("varselId" to varselId)
            )
                .map { it.zonedDateTimeOrNull("utsending") }
        }

        utsending.shouldNotBeNull()

        utsending shouldBeAfter mockedNow
        utsending.withZoneSameInstant(sendingTidssone).toLocalTime() shouldBe utsendingStart
    }

    private fun localTime(time: String) = LocalTime.parse(time)

    private fun zonedTime(time: String, date: LocalDate = LocalDate.now(sendingTidssone)): ZonedDateTime {
        return ZonedDateTime.of(date, LocalTime.parse(time), sendingTidssone)
    }

    private fun ZonedDateTime.atUtc() = withZoneSameInstant(ZoneId.of("Z"))

    private fun setMockedNow(mockedNow: ZonedDateTime): ZonedDateTime {
        mockkObject(ZonedDateTimeHelper)
        mockkObject(LocalTimeHelper)

        every { ZonedDateTimeHelper.nowAtUtc() } returns mockedNow.atUtc()
        every { ZonedDateTimeHelper.nowAt(sendingTidssone) } returns mockedNow
        every { LocalTimeHelper.localTimeAt(sendingTidssone) } returns mockedNow.toLocalTime()

        return mockedNow
    }

    private infix fun ZonedDateTime.shouldBeSameInstantAs(other: ZonedDateTime) {
        toInstant().atZone(ZoneId.of("Z")) shouldBe other.toInstant().atZone(ZoneId.of("Z"))
    }
}
