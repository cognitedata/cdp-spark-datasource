package cognite.spark.v1

import cats.effect.IO
import cognite.spark.v1.fdm.FlexibleDataModelRelationUtils
import com.cognite.sdk.scala.common.ItemsWithCursor
import com.cognite.sdk.scala.v1.GenericClient
import com.cognite.sdk.scala.v1.fdm.common.Usage
import com.cognite.sdk.scala.v1.fdm.common.properties.PropertyDefinition.ViewCorePropertyDefinition
import com.cognite.sdk.scala.v1.fdm.instances.{InstanceDefinition, TypePropertyDefinition}
import fs2.{Chunk, Stream}
import io.circe.{Decoder, Encoder}
import natchez.Trace.Implicits.noop
import org.apache.spark.TaskContext
import org.apache.spark.datasource.MetricsSource
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.sources.PrunedScan
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.{Row, SQLContext}
import org.log4s.getLogger
import sttp.client3._
import sttp.client3.circe._

import java.util.UUID
import scala.concurrent.duration._

/**
  * Read-only relation over the batch API. Polls the batch until it is ready, fetches its read
  * cursors, then pages each cursor to exhaustion through `/models/swamp/read`.
  *
  * @param config common relation configs
  * @param statusId id of the batch, returned when it was begun
  * @param usage Whether the relation is to be used for nodes or edges
  * @param typing property typing returned when the batch was begun; needed to decode instance properties
  * @param sqlContext sql context
  */
class BatchApiRelation(
    config: RelationConfig,
    statusId: UUID,
    usage: Usage,
    typing: Map[String, Map[String, Map[String, TypePropertyDefinition]]],
    pollInterval: FiniteDuration = BatchApiRelation.defaultPollInterval,
    maxPollDuration: FiniteDuration = BatchApiRelation.defaultMaxPollduration
)(val sqlContext: SQLContext)
    extends CdfRelation(config, BatchApiRelation.name)
    with PrunedScan
    with FlexibleDataModelRelationUtils {
  @transient private lazy val logger = getLogger

  private def uniqueOption[T](seq: Seq[T]): Option[T] = seq match {
    case Seq(unique) => Some(unique)
    case _ => None
  }
  override val schema: StructType = {
    val viewProperties = (for {
      inSpace <- uniqueOption(typing.values.toSeq)
      viewProps <- uniqueOption(inSpace.values.toSeq)
    } yield viewProps).getOrElse(
      throw new CdfSparkIllegalArgumentException(
        "typing must contain a single space and a single view inside that space")
    )
    deriveViewPropertySchemaWithUsageSpecificAttributes(
      usage,
      viewProperties.view.mapValues { typeProperty =>
        ViewCorePropertyDefinition(
          nullable = typeProperty.nullable,
          autoIncrement = typeProperty.autoIncrement,
          defaultValue = typeProperty.defaultValue,
          description = typeProperty.description,
          name = typeProperty.name,
          `type` = typeProperty.`type`
        )
      }.toMap
    )
  }

  override def buildScan(requiredColumns: Array[String]): RDD[Row] =
    SdkV1Rdd[InstanceDefinition, (String, String)](
      sqlContext.sparkContext,
      config,
      (instance: InstanceDefinition, _) => toRow(toProjectedInstance(instance, None, requiredColumns)),
      instance => (instance.space, instance.externalId),
      getStreams,
      // the batch API hands out disjoint cursors, so there is nothing to deduplicate
      deduplicateRows = false
    )

  // The read cursors are only known once the batch is ready, so polling happens inside the stream.
  // A single stream also means SdkV1Rdd creates exactly one Spark partition: only one task reads.
  private[v1] def getStreams(client: GenericClient[IO]): Seq[Stream[IO, InstanceDefinition]] =
    Seq(
      pollUntilReady(client)
        .evalMap(fetchCursors(client, _))
        .flatMap(cursors => Stream.emits(cursors).flatMap(readAll(client, _))))

  // HACK: RESOURCE_TYPE is sealed in the SDK, so tag with a plain string: the metrics backend only calls toString on it.
  // TODO: while the SDK does not have this resource, do this hack
  private def requestSession(client: GenericClient[IO]) = {
    val session = client.requestSession
    session.copy(
      tags = session.tags + (GenericClient.RESOURCE_TYPE_TAG -> BatchApiRelation.httpResourceType))
  }

  private def pollUntilReady(client: GenericClient[IO]): Stream[IO, UUID] =
    Stream
      .repeatEval {
        val session = requestSession(client)
        session
          .get[PollResponse, PollResponse](
            uri"${session.baseUrl}/models/swamp/poll/$statusId",
            identity
          )
          .flatTap { response =>
            IO(logger.info(s"Batch $statusId poll status: ${response.status.value}")) *>
              incPollMetrics(response.status)
          }
          .flatMap {
            case PollResponse.Ready(readyId) => IO.some(readyId)
            case PollResponse.Failed =>
              IO.raiseError(new CdfSparkException(s"Batch API batch $statusId failed"))
            case _ => IO.none
          }
      }
      .spaced(pollInterval)
      .unNone
      .head
      .timeoutOnPullTo(
        maxPollDuration,
        Stream.raiseError[IO](
          new CdfSparkException(s"Batch API batch $statusId was not ready after $maxPollDuration")))

  private def incPollMetrics(status: SyncStatus): IO[Unit] =
    IO(
      if (config.collectMetrics) {
        MetricsSource
          .getOrCreateAttemptTrackingCounter(
            config.metricsTrackAttempts,
            config.metricsPrefix,
            s"$name.poll.${status.value}",
            Option(TaskContext.get()))
          .inc()
      }
    )

  private def fetchCursors(client: GenericClient[IO], readyId: UUID): IO[Seq[String]] = {
    val session = requestSession(client)
    session.get[Seq[String], CursorsResponse](
      uri"${session.baseUrl}/models/swamp/cursors/$readyId",
      _.cursors
    )
  }

  private def readAll(client: GenericClient[IO], startCursor: String): Stream[IO, InstanceDefinition] =
    Stream.unfoldChunkEval[IO, Option[String], InstanceDefinition](Some(startCursor)) {
      case None => IO.pure(None)
      case Some(cursor) =>
        readPage(client, cursor).map(page => Some((Chunk.from(page.items), page.nextCursor)))
    }

  @transient
  implicit lazy private val instanceDecoder: Decoder[InstanceDefinition] =
    InstanceDefinition.instancePropertyDefinitionBasedInstanceDecoder(Some(typing))
  private def readPage(
      client: GenericClient[IO],
      cursor: String): IO[ItemsWithCursor[InstanceDefinition]] = {
    val session = requestSession(client)
    session.post[ItemsWithCursor[InstanceDefinition], ItemsWithCursor[InstanceDefinition], ReadRequest](
      ReadRequest(cursor),
      uri"${session.baseUrl}/models/swamp/read",
      identity
    )
  }
}

object BatchApiRelation extends NamedRelation {
  override val name: String = "batchapi"

  // Resource-type tag on HTTP requests; the SDK names its own after the uppercase resource, e.g. ASSETS.
  private val httpResourceType: String = "BATCHAPI"

  private val defaultPollInterval = 15.seconds
  private val defaultMaxPollduration = 2.hour
}

sealed trait SyncStatus { def value: String }

object SyncStatus {
  case object Pending extends SyncStatus { val value = "pending" }
  case object Backfilling extends SyncStatus { val value = "backfilling" }
  case object Progressing extends SyncStatus { val value = "progressing" }
  case object Ready extends SyncStatus { val value = "ready" }
  case object Failed extends SyncStatus { val value = "failed" }

  implicit val decoder: Decoder[SyncStatus] = Decoder.decodeString.emap {
    case "pending" => Right(Pending)
    case "backfilling" => Right(Backfilling)
    case "progressing" => Right(Progressing)
    case "ready" => Right(Ready)
    case "failed" => Right(Failed)
    case other => Left(s"Unknown SyncStatus: $other")
  }
}

sealed trait PollResponse { def status: SyncStatus }

object PollResponse {
  case object Pending extends PollResponse { val status: SyncStatus = SyncStatus.Pending }
  case object Backfilling extends PollResponse { val status: SyncStatus = SyncStatus.Backfilling }
  case object Progressing extends PollResponse { val status: SyncStatus = SyncStatus.Progressing }
  case object Failed extends PollResponse { val status: SyncStatus = SyncStatus.Failed }
  final case class Ready(readyId: UUID) extends PollResponse {
    val status: SyncStatus = SyncStatus.Ready
  }

  implicit val decoder: Decoder[PollResponse] = Decoder.instance { cursor =>
    cursor.downField("status").as[SyncStatus].flatMap {
      case SyncStatus.Pending => Right(Pending)
      case SyncStatus.Backfilling => Right(Backfilling)
      case SyncStatus.Progressing => Right(Progressing)
      case SyncStatus.Failed => Right(Failed)
      case SyncStatus.Ready => cursor.downField("readyId").as[UUID].map(Ready)
      case other =>
        Left(io.circe.DecodingFailure(s"Unknown PollResponse status: $other", cursor.history))
    }
  }
}

final case class CursorsResponse(cursors: Seq[String])

object CursorsResponse {
  implicit val decoder: Decoder[CursorsResponse] =
    Decoder.forProduct1("cursors")(CursorsResponse.apply)
}

final case class ReadRequest(cursor: String)

object ReadRequest {
  implicit val encoder: Encoder[ReadRequest] = Encoder.forProduct1("cursor")(_.cursor)
}
