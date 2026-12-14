package no.nav.tms.ekstern.varsling.bestilling

import io.kotest.matchers.nulls.shouldBeNull
import io.kotest.matchers.nulls.shouldNotBeNull
import io.kotest.matchers.shouldBe
import io.mockk.every
import io.mockk.mockkObject
import io.mockk.unmockkObject
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Nested
import org.junit.jupiter.api.Test
import java.time.LocalDate
import java.time.LocalTime
import java.time.ZoneId
import java.time.ZonedDateTime

class UtsendingsTidspunktDeciderTest {
    private val sendingTidssone = ZoneId.of("Europe/Oslo")
    private val klokkeslettMorgen = localTime("08:00")
    private val klokkeslettEttermiddag = localTime("18:00")
    private val utsendingsMargin = 30L
    private val batchDelay = 60L

    private val tidspunktDag = zonedTime("13:00")
    private val tidspunktNatt = zonedTime("02:00")
    private val tidspunktKveld = zonedTime("21:00")

    @AfterEach
    fun cleanup() {
        unmockkObject(LocalTimeHelper)
        unmockkObject(ZonedDateTimeHelper)
    }

    @Nested
    inner class `Sendingstidspunkt for system-initiert varsel uten batching eller utsatt sending` {
        @Test
        fun `når tidspunkt er innenfor utsendingsvindu er utsendingstidspunkt umiddelbart (null)`() {
            val decider = decider(
                utsendingStart = klokkeslettMorgen,
                utsendingSlutt = klokkeslettEttermiddag
            )

            setMockedNow(tidspunktDag)

            val utsending = decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = false,
                utsendingsforslag = null
            )

            utsending.shouldBeNull()
        }

        @Test
        fun `når tidspunkt er utenfor utsendingsvindu er utsendingstidspunkt starten av neste vindu`() {
            val decider = decider(
                utsendingStart = klokkeslettMorgen,
                utsendingSlutt = klokkeslettEttermiddag,
                utsendingsmarginMinutes = utsendingsMargin
            )

            val mockedNow = setMockedNow(tidspunktKveld)

            val utsending = decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = false,
                utsendingsforslag = null
            )

            utsending.shouldNotBeNull()
            utsending shouldBe mockedNow.plusDays(1).with(klokkeslettMorgen).atSendingssone()
        }

        @Test
        fun `dersom start-klokkeslett kommer etter slutt betyr det at tidsvinduet går over natten`() {
            val decider = decider(
                utsendingStart = klokkeslettEttermiddag,
                utsendingSlutt = klokkeslettMorgen
            )

            setMockedNow(tidspunktDag)
            decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = false,
                utsendingsforslag = null
            ).shouldNotBeNull()

            setMockedNow(tidspunktKveld)
            decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = false,
                utsendingsforslag = null
            ).shouldBeNull()

            setMockedNow(tidspunktNatt)
            decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = false,
                utsendingsforslag = null
            ).shouldBeNull()
        }

        @Test
        fun `når tidspunkt er innenfor marginen nær slutten av tidsvinduet, blir utsending starten av neste vindu`() {
            val decider = decider(
                utsendingStart = klokkeslettMorgen,
                utsendingSlutt = klokkeslettEttermiddag,
                utsendingsmarginMinutes = utsendingsMargin
            )

            val minutesBeforeEnd = utsendingsMargin / 2

            val mockedNow = setMockedNow(klokkeslettEttermiddag.minusMinutes(minutesBeforeEnd).toZonedTime())

            val utsending = decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = false,
                utsendingsforslag = null
            )

            utsending.shouldNotBeNull()
            utsending shouldBe mockedNow.plusDays(1).with(klokkeslettMorgen).atSendingssone()
        }

        @Test
        fun `når start- og slutt-klokkeslett er det samme regnes alle tidspunkt som innenfor tidsvinduet`() {
            val decider = decider(
                utsendingStart = klokkeslettMorgen,
                utsendingSlutt = klokkeslettMorgen,
                utsendingsmarginMinutes = 720L
            )

            setMockedNow(tidspunktDag)
            decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = false,
                utsendingsforslag = null
            ).shouldBeNull()

            setMockedNow(tidspunktKveld)
            decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = false,
                utsendingsforslag = null
            ).shouldBeNull()

            setMockedNow(tidspunktNatt)
            decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = false,
                utsendingsforslag = null
            ).shouldBeNull()
        }
    }

    @Nested
    inner class `Sendingstidspunkt for bruker-initiert varsel` {
        @Test
        fun `når tidspunkt er innenfor utsendingsvindu er utsendingstidspunkt umiddelbart (null)`() {
            val decider = decider(
                utsendingStart = klokkeslettMorgen,
                utsendingSlutt = klokkeslettEttermiddag
            )

            setMockedNow(tidspunktDag)

            val utsending = decider.decideUtsendingsTidspunkt(
                brukerinitiert = true,
                kanBatches = false,
                utsendingsforslag = null
            )

            utsending.shouldBeNull()
        }

        @Test
        fun `når tidspunkt er utenfor utsendingsvindu er utsendingstidspunkt umiddelbart (null)`() {
            val decider = decider(
                utsendingStart = klokkeslettMorgen,
                utsendingSlutt = klokkeslettEttermiddag
            )

            setMockedNow(tidspunktKveld)

            decider.decideUtsendingsTidspunkt(
                brukerinitiert = true,
                kanBatches = false,
                utsendingsforslag = null
            ).shouldBeNull()
        }
    }

    @Nested
    inner class `Sendingstidspunkt for varsling med utsatt sending` {
        @Test
        fun `når ønsket utsending er innenfor utsendingsvindu brukes det som endelig utsending `() {
            val decider = decider(
                utsendingStart = klokkeslettMorgen,
                utsendingSlutt = klokkeslettEttermiddag
            )

            val onsketUtsending = tidspunktDag.plusDays(7)

            val utsending = decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = false,
                utsendingsforslag = onsketUtsending
            )

            utsending shouldBe onsketUtsending.atSendingssone()
        }

        @Test
        fun `når ønsket utsending er utenfor utsendingsvindu er utsendingstidspunkt starten av neste vindu`() {
            val decider = decider(
                utsendingStart = klokkeslettMorgen,
                utsendingSlutt = klokkeslettEttermiddag,
                utsendingsmarginMinutes = utsendingsMargin
            )

            val onsketUtsending = tidspunktKveld.plusDays(7)

            val utsending = decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = false,
                utsendingsforslag = onsketUtsending
            )

            utsending.shouldNotBeNull()
            utsending shouldBe onsketUtsending.plusDays(1).with(klokkeslettMorgen).atSendingssone()
        }

        @Test
        fun `når ønsket utsending er innenfor marginen nær slutten av tidsvinduet, blir utsendingstidspunkt starten av neste vindu`() {
            val decider = decider(
                utsendingStart = klokkeslettMorgen,
                utsendingSlutt = klokkeslettEttermiddag,
                utsendingsmarginMinutes = utsendingsMargin
            )

            val minutesBeforeEnd = utsendingsMargin / 2

            val onsketUtsending = klokkeslettEttermiddag
                .minusMinutes(minutesBeforeEnd)
                .toZonedTime()
                .plusDays(7)

            val utsending = decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = false,
                utsendingsforslag = onsketUtsending
            )

            utsending.shouldNotBeNull()
            utsending shouldBe onsketUtsending.plusDays(1).with(klokkeslettMorgen).atSendingssone()
        }

        @Test
        fun `når start- og slutt-klokkeslett er det samme regnes alle ønskede utsendinger som innenfor tidsvinduet`() {
            val decider = decider(
                utsendingStart = klokkeslettMorgen,
                utsendingSlutt = klokkeslettMorgen,
                utsendingsmarginMinutes = 720L
            )

            val onsketTidspunktDag = tidspunktDag.plusDays(7)
            val onsketTidspunktKveld = tidspunktKveld.plusDays(7)
            val onsketTidspunktNatt = tidspunktNatt.plusDays(7)

            decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = false,
                utsendingsforslag = onsketTidspunktDag
            ) shouldBe onsketTidspunktDag.atSendingssone()

            decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = false,
                utsendingsforslag = onsketTidspunktKveld
            ) shouldBe onsketTidspunktKveld.atSendingssone()

            decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = false,
                utsendingsforslag = onsketTidspunktNatt
            ) shouldBe onsketTidspunktNatt.atSendingssone()
        }

        @Test
        fun `når ønsket utsending allerede er passert brukes nåværende tidspunkt i stedet`() {
            val decider = decider(
                utsendingStart = klokkeslettMorgen,
                utsendingSlutt = klokkeslettEttermiddag
            )

            val onsketUtsending = zonedTime("12:00").minusDays(7)

            setMockedNow(tidspunktDag)
            decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = false,
                utsendingsforslag = onsketUtsending
            ) shouldBe null

            setMockedNow(tidspunktNatt)
            decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = false,
                utsendingsforslag = onsketUtsending
            ).shouldNotBeNull()
        }
    }

    @Nested
    inner class `Sendingstidspunkt for batchet varsling` {
        @Test
        fun `når beregnet utsending faller innenfor utsendingsvindu brukes det som utsendingstidpunkt`() {
            val decider = decider(
                utsendingStart = klokkeslettMorgen,
                utsendingSlutt = klokkeslettEttermiddag
            )

            val mockedNow = setMockedNow(tidspunktDag)
            val utsending = decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = true,
                utsendingsforslag = null
            )

            utsending shouldBe mockedNow.plusMinutes(batchDelay).atSendingssone()
        }

        @Test
        fun `når beregnet utsending er utenfor utsendingsvindu er utsendingstidspunkt starten av neste vindu`() {
            val decider = decider(
                utsendingStart = klokkeslettMorgen,
                utsendingSlutt = klokkeslettEttermiddag,
                utsendingsmarginMinutes = utsendingsMargin
            )

            val mockedNow = setMockedNow(tidspunktKveld)

            val utsending = decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = true,
                utsendingsforslag = null
            )

            utsending.shouldNotBeNull()
            utsending shouldBe mockedNow.plusDays(1).with(klokkeslettMorgen).atSendingssone()
        }

        @Test
        fun `når beregnet utsending er innenfor marginen nær slutten av tidsvinduet, blir utsending starten av neste vindu`() {
            val decider = decider(
                utsendingStart = klokkeslettMorgen,
                utsendingSlutt = klokkeslettEttermiddag,
                utsendingsmarginMinutes = utsendingsMargin
            )

            val minutesBeforeEnd = utsendingsMargin / 2

            val mockedNow = setMockedNow(klokkeslettEttermiddag.minusMinutes(minutesBeforeEnd).toZonedTime())

            val utsending = decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = true,
                utsendingsforslag = null
            )

            utsending.shouldNotBeNull()
            utsending shouldBe mockedNow.plusDays(1).with(klokkeslettMorgen).atSendingssone()
        }

        @Test
        fun `når vi er innenfor utsendingsvinduet, men beregnet utsending faller utenfor, blir endelig utsending slutten av vinduet`() {
            val decider = decider(
                utsendingStart = klokkeslettMorgen,
                utsendingSlutt = klokkeslettEttermiddag,
                utsendingsmarginMinutes = utsendingsMargin
            )

            val minutesBeforeEnd = batchDelay / 2

            val mockedNow = setMockedNow(klokkeslettEttermiddag.minusMinutes(minutesBeforeEnd).toZonedTime())

            val utsending = decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = true,
                utsendingsforslag = null
            )

            utsending.shouldNotBeNull()
            utsending shouldBe mockedNow.with(klokkeslettEttermiddag.minusMinutes(utsendingsMargin)).atSendingssone()
        }

        @Test
        fun `når start- og slutt-klokkeslett er det samme regnes alle beregnede utsendinger som innenfor tidsvinduet`() {
            val decider = decider(
                utsendingStart = klokkeslettMorgen,
                utsendingSlutt = klokkeslettMorgen,
                utsendingsmarginMinutes = 720L
            )

            setMockedNow(tidspunktDag)
            decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = true,
                utsendingsforslag = null
            ) shouldBe tidspunktDag.plusMinutes(batchDelay).atSendingssone()

            setMockedNow(tidspunktKveld)
            decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = true,
                utsendingsforslag = null
            ) shouldBe tidspunktKveld.plusMinutes(batchDelay).atSendingssone()

            setMockedNow(tidspunktNatt)
            decider.decideUtsendingsTidspunkt(
                brukerinitiert = false,
                kanBatches = true,
                utsendingsforslag = null
            ) shouldBe tidspunktNatt.plusMinutes(batchDelay).atSendingssone()
        }
    }

    private fun decider(
        utsendingStart: LocalTime = klokkeslettMorgen,
        utsendingSlutt: LocalTime = klokkeslettEttermiddag,
        timezone: ZoneId = sendingTidssone,
        utsendingsmarginMinutes: Long = utsendingsMargin,
        batchDelayMinutes: Long = batchDelay
    ) = UtsendingsTidspunktDecider(
        utsendingStart = utsendingStart,
        utsendingSlutt = utsendingSlutt,
        sendingstidssone = timezone,
        utsendingsmarginMinutes = utsendingsmarginMinutes,
        batchDelayMinutes = batchDelayMinutes
    )

    private fun LocalTime.toZonedTime() = ZonedDateTime.now(sendingTidssone).with(this)

    private fun localTime(time: String) = LocalTime.parse(time)

    private fun zonedTime(time: String, date: LocalDate = LocalDate.now(sendingTidssone)): ZonedDateTime {
        return ZonedDateTime.of(date, LocalTime.parse(time), sendingTidssone)
    }

    private fun ZonedDateTime.atUtc() = withZoneSameInstant(ZoneId.of("Z"))
    private fun ZonedDateTime.atSendingssone() = withZoneSameInstant(sendingTidssone)

    private fun setMockedNow(mockedNow: ZonedDateTime): ZonedDateTime {
        mockkObject(ZonedDateTimeHelper)
        mockkObject(LocalTimeHelper)

        every { ZonedDateTimeHelper.nowAtUtc() } returns mockedNow.atUtc()
        every { ZonedDateTimeHelper.nowAt(sendingTidssone) } returns mockedNow
        every { LocalTimeHelper.localTimeAt(sendingTidssone) } returns mockedNow.toLocalTime()

        return mockedNow
    }
}
