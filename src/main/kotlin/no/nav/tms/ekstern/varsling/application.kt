package no.nav.tms.ekstern.varsling

import io.confluent.kafka.serializers.KafkaAvroSerializer
import io.confluent.kafka.serializers.KafkaAvroSerializerConfig
import kotlinx.coroutines.runBlocking
import no.nav.tms.common.kubernetes.PodLeaderElection
import no.nav.tms.common.postgres.Postgres
import no.nav.tms.common.util.config.StringEnvVar.getEnvVar
import no.nav.tms.ekstern.varsling.arkiv.ArkivRepository
import no.nav.tms.ekstern.varsling.arkiv.PeriodicArchiver
import no.nav.tms.ekstern.varsling.bestilling.EksternVarslingBestillingRepository
import no.nav.tms.ekstern.varsling.bestilling.InaktivertVarselSubscriber
import no.nav.tms.ekstern.varsling.bestilling.OpprettetVarselSubscriber
import no.nav.tms.ekstern.varsling.bestilling.UtsendingsTidspunktDecider
import no.nav.tms.ekstern.varsling.recordqueue.DoknotStopQueueRepository
import no.nav.tms.ekstern.varsling.recordqueue.PeriodicDoknotStoppQueueProcessor
import no.nav.tms.ekstern.varsling.recordqueue.PeriodicStatusOppdatertQueueProcessor
import no.nav.tms.ekstern.varsling.recordqueue.StatusOppdatertQueueRepository
import no.nav.tms.ekstern.varsling.status.EksternStatusRepository
import no.nav.tms.ekstern.varsling.status.EksternStatusUpdater
import no.nav.tms.ekstern.varsling.status.EksternVarslingOppdatertProducer
import no.nav.tms.ekstern.varsling.status.EksternVarslingStatusSubscriber
import no.nav.tms.ekstern.varsling.utsending.EksternVarslingUtsendingRepository
import no.nav.tms.ekstern.varsling.utsending.PeriodicVarselSender
import no.nav.tms.ekstern.varsling.utsending.PreferertKanalDecider
import no.nav.tms.kafka.application.Domain
import no.nav.tms.kafka.application.KafkaApplication
import no.nav.tms.kafka.producer.KafkaProducerBuilder
import org.apache.kafka.common.serialization.StringSerializer
import org.flywaydb.core.Flyway


fun main() {
    val environment = Environment()

    val database = Postgres.connectToJdbcUrl(environment.jdbcUrl)
    val eksternVarselRepository = EksternVarslingBestillingRepository(database)

    val doknotStopQueueRepository = DoknotStopQueueRepository(database)
    val statusOppdatertQueueRepository = StatusOppdatertQueueRepository(database)

    val kanalDecider = PreferertKanalDecider(
        environment.smsSendingStart,
        environment.smsSendingEnd,
        environment.varslingTidssone
    )

    val statusOppdatertProducer = EksternVarslingOppdatertProducer(
        queueRepository = statusOppdatertQueueRepository,
    )

    val leaderElection = PodLeaderElection()

    val varselSender = PeriodicVarselSender(
        repository = EksternVarslingUtsendingRepository(database),
        kanalDecider = kanalDecider,
        kafkaProducer = avroRecordProducer(),
        doknotTopic = environment.doknotTopic,
        leaderElection = leaderElection,
        statusProducer = statusOppdatertProducer
    )

    val eksternStatusUpdater = EksternStatusUpdater(
        repository = EksternStatusRepository(database),
        eksternVarslingOppdatertProducer = statusOppdatertProducer
    )

    val doknotStopQueueProcessor = PeriodicDoknotStoppQueueProcessor(
        repository = doknotStopQueueRepository,
        recordProducer = avroRecordProducer(),
        leaderElection = leaderElection,
        doknotStoppTopic = environment.doknotStoppTopic,
    )

    val statusOppdatertQueueProcessor = PeriodicStatusOppdatertQueueProcessor(
        repository = statusOppdatertQueueRepository,
        recordProducer = KafkaProducerBuilder.stringProducer(),
        leaderElection = leaderElection,
        varseltopic = environment.varseltopic
    )

    val archiver = PeriodicArchiver(
        arkivRepository = ArkivRepository(database),
        ageThresholdDaysOpprettet = environment.archivingThresholdOpprettet,
        ageThresholdDaysFerdigstilt = environment.archivingThresholdFerdigstilt,
        leaderElection = leaderElection,
    )

    val utsendingsTidspunktDecider = UtsendingsTidspunktDecider(
        utsendingStart = environment.varselSendingStart,
        utsendingSlutt = environment.varselSendingSlutt,
        sendingstidssone = environment.varslingTidssone,
        utsendingsmarginMinutes = environment.utsendingMarginMinutes,
        batchDelayMinutes = environment.batchDelayMinutes
    )

    KafkaApplication.build {
        kafkaConfig {
            groupId = environment.groupId
            readTopics(environment.varseltopic)
        }
        subscribers(
            OpprettetVarselSubscriber(
                repository = eksternVarselRepository,
                statusProducer = statusOppdatertProducer,
                utsendingsTidspunktDecider = utsendingsTidspunktDecider
            ),
            InaktivertVarselSubscriber(
                eksternVarselRepository,
                doknotStopQueueRepository
            ),
            EksternVarslingStatusSubscriber(eksternStatusUpdater),
        )

        onStartup {
            Flyway.configure()
                .dataSource(database.dataSource)
                .load()
                .migrate()
        }

        onReady {
            varselSender.start()
            doknotStopQueueProcessor.start()
            statusOppdatertQueueProcessor.start()
            archiver.start()
        }

        onShutdown {
            runBlocking {
                varselSender.stop()
                doknotStopQueueProcessor.stop()
                doknotStopQueueProcessor.flushAndClose()
                statusOppdatertQueueProcessor.stop()
                statusOppdatertQueueProcessor.flushAndClose()
            }
        }

        healthCheck("Varselsender", varselSender::isHealthy)
        healthCheck("DoknotStopQueueProcessor", doknotStopQueueProcessor::isHealthy)
        healthCheck("StatusOppdatertQueueProcessor", statusOppdatertQueueProcessor::isHealthy)
        healthCheck("Archiver", archiver::isHealthy)

        minSideMdc {
            domain = Domain.varsel

            idSupplier { message ->
                val varselIdNode = message.json.get("varselId")
                val eventIdNode = message.json.get("eventId")

                if (varselIdNode?.isTextual == true) {
                    varselIdNode.asText()
                } else if (eventIdNode?.isTextual == true) {
                    eventIdNode.asText()
                } else {
                    "N/A"
                }
            }

            producedBySupplier { message ->
                val produsentNode = message.json.get("produsent")

                if (produsentNode?.isObject == true) {
                    val cluster = produsentNode["cluster"].asText()
                    val namespace = produsentNode["namespace"].asText()
                    val appnavn = produsentNode["appnavn"].asText()

                    "$cluster:$namespace:$appnavn"
                } else {
                    val bestillerNode = message.json.get("bestillerAppnavn")

                    if (bestillerNode?.isTextual == true) {
                        bestillerNode.asText()
                    } else {
                        null
                    }
                }
            }
        }

    }.start()
}

private fun <T> avroRecordProducer() = KafkaProducerBuilder.producer<String, T>(
    keySerializer = StringSerializer::class,
    valueSerializer = KafkaAvroSerializer::class
) {
    val schemaRegistry: String = getEnvVar("KAFKA_SCHEMA_REGISTRY")
    val schemaRegistryUser: String = getEnvVar("KAFKA_SCHEMA_REGISTRY_USER")
    val schemaRegistryPassword: String = getEnvVar("KAFKA_SCHEMA_REGISTRY_PASSWORD")

    put(KafkaAvroSerializerConfig.BASIC_AUTH_CREDENTIALS_SOURCE, "USER_INFO")
    put(KafkaAvroSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistry)
    put(KafkaAvroSerializerConfig.USER_INFO_CONFIG, "$schemaRegistryUser:$schemaRegistryPassword")
}

object TmsEksternVarsling {
    const val appnavn = "tms-ekstern-varsling"
}
