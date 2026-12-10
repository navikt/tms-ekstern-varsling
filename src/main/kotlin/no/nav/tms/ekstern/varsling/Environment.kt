package no.nav.tms.ekstern.varsling

import no.nav.tms.common.util.config.BooleanEnvVar.getEnvVarAsBoolean
import no.nav.tms.common.util.config.LongEnvVar.getEnvVarAsLong
import no.nav.tms.common.util.config.StringEnvVar.getEnvVar
import java.time.LocalTime
import java.time.ZoneId

data class Environment(
    val jdbcUrl: String = getEnvVar("DB_JDBC_URL"),
    val varseltopic: String = getEnvVar("VARSEL_TOPIC"),
    val doknotTopic: String = getEnvVar("DOKNOTIFIKASJON_TOPIC"),
    val doknotStoppTopic: String = getEnvVar("DOKNOTIFIKASJON_STOP_TOPIC"),
    val groupId: String = getEnvVar("KAFKA_GROUP_ID"),
    val enableBatch: Boolean = getEnvVarAsBoolean("ENABLE_BATCH"),
    val varslingTidssone: ZoneId = getEnvVar("VARSLING_TIDSSONE").let(ZoneId::of),
    val smsSendingStart: LocalTime = getEnvVar("SMS_SENDING_START").let(LocalTime::parse),
    val smsSendingEnd: LocalTime = getEnvVar("SMS_SENDING_END").let(LocalTime::parse),
    val archivingThresholdOpprettet: Long = getEnvVarAsLong("ARCHIVING_THRESHOLD_OPPRETTET"),
    val archivingThresholdFerdigstilt: Long = getEnvVarAsLong("ARCHIVING_THRESHOLD_FERDIGSTILT"),
    val batchDelayMinutes: Long = getEnvVarAsLong("BATCH_DELAY_MINUTES"),
    val varselSendingStart: LocalTime = getEnvVar("VARSEL_SENDING_START").let(LocalTime::parse),
    val varselSendingSlutt: LocalTime = getEnvVar("VARSEL_SENDING_END").let(LocalTime::parse),
    val utsendingMarginMinutes: Long = getEnvVarAsLong("UTSENDING_MARGIN_MINUTES")
)
