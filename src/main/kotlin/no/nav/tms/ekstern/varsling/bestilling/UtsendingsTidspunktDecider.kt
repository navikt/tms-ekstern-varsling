package no.nav.tms.ekstern.varsling.bestilling

import no.nav.tms.ekstern.varsling.bestilling.LocalTimeHelper.localTimeAt
import no.nav.tms.ekstern.varsling.bestilling.ZonedDateTimeHelper.nowAt
import java.time.LocalTime
import java.time.ZoneId
import java.time.ZonedDateTime

class UtsendingsTidspunktDecider(
    utsendingStart: LocalTime,
    utsendingSlutt: LocalTime,
    utsendingsmarginMinutes: Long,
    private val sendingstidssone: ZoneId,
    private val batchDelayMinutes: Long
) {
    private val utsendingsvindu = Tidsvindu(
        sendingstidssone,
        utsendingStart,
        utsendingSlutt,
        utsendingsmarginMinutes
    )

    fun decideUtsendingsTidspunkt(
        brukerinitiert: Boolean,
        kanBatches: Boolean,
        utsendingsforslag: ZonedDateTime?
    ): ZonedDateTime? {
        return when {
            brukerinitiert -> null
            utsendingsforslag != null -> forslagEllerNesteMulige(utsendingsforslag)
            kanBatches -> alminneligBatchtidEllerNesteMulige()
            else -> umiddelbartEllerNesteMulige()
        }
    }

    private fun alminneligBatchtidEllerNesteMulige(): ZonedDateTime {
        return if (nowAtSendingstidssone().plusMinutes(batchDelayMinutes) in utsendingsvindu) {
            nowAtSendingstidssone().plusMinutes(batchDelayMinutes)
        } else if(nowAtSendingstidssone() in utsendingsvindu) {
            utsendingsvindu.nesteSlutt()
        } else {
            utsendingsvindu.nesteStart()
        }
    }

    private fun umiddelbartEllerNesteMulige(): ZonedDateTime? {
        return if (nowAtSendingstidssone() in utsendingsvindu) {
            null
        } else {
            utsendingsvindu.nesteStart()
        }
    }

    private fun forslagEllerNesteMulige(utsendingsforslag: ZonedDateTime): ZonedDateTime? {
        return if (utsendingsforslag <= nowAtSendingstidssone()) {
            umiddelbartEllerNesteMulige()
        } else if (utsendingsforslag in utsendingsvindu) {
            utsendingsforslag
        } else {
            utsendingsvindu.nesteStart(relativeTo = utsendingsforslag)
        }
    }

    private fun nowAtSendingstidssone() = nowAt(sendingstidssone)

    private inner class Tidsvindu(
        private val tidssone: ZoneId,
        private val start: LocalTime,
        private val slutt: LocalTime,
        marginMinutes: Long
    ) {
        private val sammeDag = slutt > start
        private val sluttWithMargin = (slutt.minusMinutes(marginMinutes))

        operator fun contains(tid: ZonedDateTime): Boolean {
            if (start == slutt) {
                return true // Ignorer margin hvis tid spenner hele dagen. F. eks. start = 00:00 og slutt = 00:00
            }

            val lokaltid = tid.withZoneSameInstant(tidssone).toLocalTime()

            return if (sammeDag) {
                lokaltid in start..sluttWithMargin
            } else {
                lokaltid !in sluttWithMargin..start
            }
        }

        fun nesteSlutt(): ZonedDateTime {
            return nowAtSendingstidssone().with(sluttWithMargin)
        }

        fun nesteStart(relativeTo: ZonedDateTime? = null): ZonedDateTime {
            return if (relativeTo != null) {
                val timezoneAdjusted = relativeTo.withZoneSameInstant(tidssone)
                val localTime = timezoneAdjusted.toLocalTime()

                if (localTime < start) {
                    timezoneAdjusted.with(start)
                } else {
                    timezoneAdjusted.plusDays(1).with(start)
                }
            } else {
                if (localTimeAt(tidssone) < start) {
                    nowAtSendingstidssone().with(start)
                } else {
                    nowAtSendingstidssone().plusDays(1).with(start)
                }
            }
        }
    }
}
