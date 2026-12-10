package no.nav.tms.ekstern.varsling.bestilling

import com.fasterxml.jackson.databind.JsonNode
import java.time.*
import java.time.format.DateTimeParseException
import java.time.temporal.ChronoUnit

object ZonedDateTimeHelper {
    fun nowAtUtc(): ZonedDateTime = ZonedDateTime.now(ZoneOffset.UTC).truncatedTo(ChronoUnit.MILLIS)
    fun nowAt(timezone: ZoneId): ZonedDateTime = ZonedDateTime.now(timezone).truncatedTo(ChronoUnit.MILLIS)

    fun JsonNode.asZonedDateTime(): ZonedDateTime {
        return parseZonedDateTimeDefaultUtc(asText())
    }

    fun JsonNode.asOptionalZonedDateTime(): ZonedDateTime? {
        return takeIf(JsonNode::isTextual)
            ?.asText()
            ?.takeIf(String::isNotEmpty)
            ?.let { parseZonedDateTimeDefaultUtc(it) }
    }



    private fun parseZonedDateTimeDefaultUtc(dateTimeString: String): ZonedDateTime {
        return try {
            return ZonedDateTime.parse(dateTimeString)
        } catch (e: DateTimeParseException) {
            LocalDateTime.parse(dateTimeString).atZone(ZoneId.of("UTC"))
        }
    }
}

object LocalTimeHelper {
    fun localTimeAt(timezone: ZoneId) = LocalTime.now(timezone).truncatedTo(ChronoUnit.MILLIS)
}
