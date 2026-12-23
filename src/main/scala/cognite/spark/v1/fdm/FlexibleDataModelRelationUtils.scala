package cognite.spark.v1.fdm

import cats.implicits._
import cognite.spark.v1.{
  CdfRelation,
  CdfSparkException,
  CdfSparkIllegalArgumentException,
  FieldNotSpecified,
  FieldNull,
  FieldSpecified,
  OptionalField
}
import com.cognite.sdk.scala.v1.fdm.common.DirectRelationReference
import com.cognite.sdk.scala.v1.fdm.common.filters.FilterDefinition
import com.cognite.sdk.scala.v1.fdm.common.properties.PropertyDefinition._
import com.cognite.sdk.scala.v1.fdm.common.properties.PropertyType.{
  CDFExternalIdReference,
  DirectNodeRelationProperty,
  EnumProperty,
  FileReference,
  PrimitiveProperty,
  SequenceReference,
  TextProperty,
  TimeSeriesReference
}
import com.cognite.sdk.scala.v1.fdm.common.properties.{
  ListablePropertyType,
  PrimitivePropType,
  PropertyDefinition
}
import com.cognite.sdk.scala.v1.fdm.common.Usage
import com.cognite.sdk.scala.v1.fdm.common.sources.SourceReference
import com.cognite.sdk.scala.v1.fdm.instances.InstanceDeletionRequest.{
  EdgeDeletionRequest,
  NodeDeletionRequest
}
import com.cognite.sdk.scala.v1.fdm.instances.NodeOrEdgeCreate.{EdgeWrite, NodeWrite}
import com.cognite.sdk.scala.v1.fdm.instances.{
  EdgeOrNodeData,
  InstanceDefinition,
  InstanceDeletionRequest,
  InstancePropertyValue,
  NodeOrEdgeCreate
}
import io.circe.syntax.EncoderOps
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.GenericRow
import org.apache.spark.sql.types._

import java.time._
import scala.util.{Failure, Success, Try}

final case class ProjectedFlexibleDataModelInstance(
    space: String,
    externalId: String,
    properties: Array[Any])

trait FlexibleDataModelRelationUtils {

  this: CdfRelation =>
  protected def toRow(a: ProjectedFlexibleDataModelInstance): Row = {
    if (config.collectMetrics) {
      itemsRead.inc()
    }
    new GenericRow(a.properties.map {
      // For startNode, endNode, type & DirectRelationReference & list of DirectRelationReference
      case a: Array[Array[Any]] => a.map(new GenericRow(_))
      case a: Array[Any] => new GenericRow(a)
      case e => e
    })
  }

  protected[spark] def toProjectedInstance(
      i: InstanceDefinition,
      cursor: Option[String],
      selectedInstanceProps: Array[String]): ProjectedFlexibleDataModelInstance = {
    // Merging all the properties without considering the space & view/container externalId
    // At the time of this impl there is no requirement to consider properties with same name
    // in different view/containers

    val allAvailablePropValues: Map[String, InstancePropertyValue] =
      i.properties.getOrElse(Map.empty).values.flatMap(_.values).fold(Map.empty)(_ ++ _)
    i match {
      case n: InstanceDefinition.NodeDefinition =>
        ProjectedFlexibleDataModelInstance(
          externalId = n.externalId,
          properties = selectedInstanceProps.map {
            case s if s.equalsIgnoreCase("space") => n.space
            case s if s.equalsIgnoreCase("spaceExternalId") => n.space
            case s if s.equalsIgnoreCase("externalId") => n.externalId
            case s if s.equalsIgnoreCase("metadata.cursor") => cursor.getOrElse("")
            case s if s.equalsIgnoreCase("_type") =>
              n.`type`.map(t => Array(t.space, t.externalId)).orNull
            case s if s.equalsIgnoreCase("node.version") => n.version.getOrElse(-1)
            case s if s.equalsIgnoreCase("node.lastUpdatedTime") => n.lastUpdatedTime
            case s if s.equalsIgnoreCase("node.deletedTime") => n.deletedTime.getOrElse(0L)
            case s if s.equalsIgnoreCase("node.createdTime") => n.createdTime
            case p => allAvailablePropValues.get(p).map(it => extractInstancePropertyValue(p, it)).orNull
          },
          space = n.space
        )
      case e: InstanceDefinition.EdgeDefinition =>
        ProjectedFlexibleDataModelInstance(
          externalId = e.externalId,
          properties = selectedInstanceProps.map {
            case s if s.equalsIgnoreCase("space") => e.space
            case s if s.equalsIgnoreCase("spaceExternalId") => e.space
            case s if s.equalsIgnoreCase("externalId") => e.externalId
            case s if s.equalsIgnoreCase("startNode") => Array(e.startNode.space, e.startNode.externalId)
            case s if s.equalsIgnoreCase("endNode") => Array(e.endNode.space, e.endNode.externalId)
            case s if s.equalsIgnoreCase("_type") => Array(e.`type`.space, e.`type`.externalId)
            case s if s.equalsIgnoreCase("type") => Array(e.`type`.space, e.`type`.externalId)
            case s if s.equalsIgnoreCase("metadata.cursor") => cursor.getOrElse("")
            case s if s.equalsIgnoreCase("edge.version") => e.version.getOrElse(-1)
            case s if s.equalsIgnoreCase("edge.lastUpdatedTime") => e.lastUpdatedTime
            case s if s.equalsIgnoreCase("edge.deletedTime") => e.deletedTime.getOrElse(0L)
            case s if s.equalsIgnoreCase("edge.createdTime") => e.createdTime
            case p => allAvailablePropValues.get(p).map(it => extractInstancePropertyValue(p, it)).orNull
          },
          space = e.space
        )
    }
  }

  private def extractInstancePropertyValue(key: String, value: InstancePropertyValue): Any =
    FlexibleDataModelRelationUtils.extractInstancePropertyValue(schema.apply(key).dataType, value)

  protected def relationReferenceSchema(
      name: String,
      nullable: Boolean,
      list: Boolean = false): StructField =
    if (list) {
      DataTypes.createStructField(
        name,
        DataTypes.createArrayType(relationReferenceInnerStruct()),
        nullable
      )
    } else {
      DataTypes.createStructField(
        name,
        relationReferenceInnerStruct(),
        nullable
      )
    }
  private def relationReferenceInnerStruct(): StructType =
    DataTypes.createStructType(
      Array(
        DataTypes.createStructField("space", DataTypes.StringType, false),
        DataTypes.createStructField("externalId", DataTypes.StringType, false)
      )
    )
  protected def deriveViewPropertySchemaWithUsageSpecificAttributes(
      usage: Usage,
      viewProps: Map[String, ViewPropertyDefinition]): StructType = {
    def primitivePropTypeToSparkDataType(ppt: PrimitivePropType): DataType = ppt match {
      case PrimitivePropType.Timestamp => DataTypes.TimestampType
      case PrimitivePropType.Date => DataTypes.DateType
      case PrimitivePropType.Boolean => DataTypes.BooleanType
      case PrimitivePropType.Float32 => DataTypes.FloatType
      case PrimitivePropType.Float64 => DataTypes.DoubleType
      case PrimitivePropType.Int32 => DataTypes.IntegerType
      case PrimitivePropType.Int64 => DataTypes.LongType
      case PrimitivePropType.Json => DataTypes.StringType
    }

    val fields = viewProps.flatMap {
      case (propName, propDef) =>
        propDef match {
          case corePropDef: PropertyDefinition.ViewCorePropertyDefinition =>
            val nullable = corePropDef.nullable.getOrElse(true)
            corePropDef.`type` match {
              case t: DirectNodeRelationProperty if t.isList =>
                Vector(relationReferenceSchema(propName, nullable = nullable, list = true))
              case _: DirectNodeRelationProperty =>
                Vector(relationReferenceSchema(propName, nullable = nullable))
              case t: TextProperty if t.isList =>
                Vector(
                  DataTypes.createStructField(
                    propName,
                    DataTypes.createArrayType(DataTypes.StringType, nullable),
                    nullable))
              case _: TextProperty =>
                Vector(DataTypes.createStructField(propName, DataTypes.StringType, nullable))
              case _: EnumProperty =>
                Vector(DataTypes.createStructField(propName, DataTypes.StringType, nullable))
              case p @ PrimitiveProperty(ppt, _) if p.isList =>
                Vector(
                  DataTypes.createStructField(
                    propName,
                    DataTypes.createArrayType(primitivePropTypeToSparkDataType(ppt), nullable),
                    nullable))
              case PrimitiveProperty(ppt, _) =>
                Vector(
                  DataTypes.createStructField(propName, primitivePropTypeToSparkDataType(ppt), nullable))
              case p: CDFExternalIdReference if p.isList =>
                Vector(
                  DataTypes.createStructField(
                    propName,
                    DataTypes.createArrayType(DataTypes.StringType, nullable),
                    nullable))
              case _: CDFExternalIdReference =>
                Vector(DataTypes.createStructField(propName, DataTypes.StringType, nullable))
            }
          case _ => Vector.empty
        }
    } ++ usageBasedSchemaAttributes(usage) ++ metadataAttributes()
    DataTypes.createStructType(fields.toArray)
  }

  protected def metadataAttributes(): Array[StructField] = Array.empty

  // schema fields for relation references and node/edge identifiers
  protected def usageBasedSchemaAttributes(usage: Usage): Array[StructField] = {
    val nodeAttributes = Array(
      DataTypes.createStructField("node.version", DataTypes.LongType, true),
      DataTypes.createStructField("node.createdTime", DataTypes.LongType, true),
      DataTypes.createStructField("node.lastUpdatedTime", DataTypes.LongType, true),
      DataTypes.createStructField("node.deletedTime", DataTypes.LongType, true),
    )

    val edgeAttributes = Array(
      DataTypes.createStructField("edge.version", DataTypes.LongType, true),
      DataTypes.createStructField("edge.createdTime", DataTypes.LongType, true),
      DataTypes.createStructField("edge.lastUpdatedTime", DataTypes.LongType, true),
      DataTypes.createStructField("edge.deletedTime", DataTypes.LongType, true),
      relationReferenceSchema("type", nullable = true)
    )

    val baseAttributes = Array(
      DataTypes.createStructField("space", DataTypes.StringType, false),
      DataTypes.createStructField("externalId", DataTypes.StringType, false)
    )

    def relationReferenceAttributes(nullable: Boolean) = Array(
      relationReferenceSchema("startNode", nullable),
      relationReferenceSchema("endNode", nullable)
    )

    def typeAttribute(nullable: Boolean) =
      Array(
        relationReferenceSchema("_type", nullable),
      )

    usage match {
      case Usage.Node =>
        baseAttributes ++ nodeAttributes ++ typeAttribute(true)
      case Usage.Edge =>
        baseAttributes ++ edgeAttributes ++ typeAttribute(false) ++ relationReferenceAttributes(false)
      case Usage.All =>
        baseAttributes ++ nodeAttributes ++ edgeAttributes ++ typeAttribute(true) ++ relationReferenceAttributes(
          true)
    }
  }
}

object FlexibleDataModelRelationUtils {
  private[spark] def createNodes(
      rows: Seq[Row],
      schema: StructType,
      propertyDefMap: Map[String, ViewPropertyDefinition],
      source: Option[SourceReference],
      instanceSpace: Option[String],
      ignoreNullFields: Boolean = true): Either[CdfSparkException, Vector[NodeWrite]] =
    validateSourceSchema(source, schema, propertyDefMap) *> createNodeWriteData(
      schema,
      source,
      propertyDefMap,
      rows,
      instanceSpace,
      ignoreNullFields)

  private[spark] def createEdges(
      rows: Seq[Row],
      schema: StructType,
      propertyDefMap: Map[String, ViewPropertyDefinition],
      source: Option[SourceReference],
      instanceSpace: Option[String],
      ignoreNullFields: Boolean = true): Either[CdfSparkException, Vector[EdgeWrite]] =
    validateSourceSchema(source, schema, propertyDefMap) *> createEdgeWriteData(
      schema,
      source,
      propertyDefMap,
      rows,
      instanceSpace,
      ignoreNullFields)

  private[spark] def createNodesOrEdges(
      rows: Seq[Row],
      schema: StructType,
      propertyDefMap: Map[String, ViewPropertyDefinition],
      source: Option[SourceReference],
      instanceSpace: Option[String],
      ignoreNullFields: Boolean = true
  ): Either[CdfSparkException, Vector[NodeOrEdgeCreate]] =
    rows.toVector.traverse { row =>
      for {
        space <- extractSpaceOrDefault(schema, row, instanceSpace)
        externalId <- extractExternalId(schema, row)
        props <- extractInstancePropertyValues(
          propertyDefMap,
          schema,
          instanceSpace.orElse(Some(space)),
          ignoreNullFields,
          row)
        writeData <- createNodeOrEdgeWriteData(
          externalId = externalId,
          instanceSpace = space,
          source,
          nodeTypeDirectRelation =
            extractNodeTypeDirectRelation(schema, instanceSpace.orElse(Some(space)), row).toOption,
          edgeTypeDirectRelation =
            extractEdgeTypeDirectRelation(schema, instanceSpace.orElse(Some(space)), row).toOption,
          startNodeRelation =
            extractEdgeStartNodeDirectRelation(schema, instanceSpace.orElse(Some(space)), row).toOption,
          endNodeRelation =
            extractEdgeEndNodeDirectRelation(schema, instanceSpace.orElse(Some(space)), row).toOption,
          props,
          row
        )
      } yield writeData
    }

  private[spark] def createConnectionInstances(
      edgeType: DirectRelationReference,
      schema: StructType,
      rows: Seq[Row],
      instanceSpace: Option[String]): Either[CdfSparkException, Vector[EdgeWrite]] =
    createConnectionInstanceWriteData(
      schema,
      edgeType,
      rows,
      instanceSpace
    )

  private[spark] def createNodeDeleteData(
      schema: StructType,
      rows: Seq[Row],
      instanceSpace: Option[String]): Either[CdfSparkException, Vector[InstanceDeletionRequest]] =
    rows.toVector.traverse { row =>
      for {
        spaceExtId <- extractSpaceOrDefault(schema, row, instanceSpace)
        extId <- extractExternalId(schema, row)
      } yield NodeDeletionRequest(space = spaceExtId, externalId = extId)
    }

  private[spark] def createEdgeDeleteData(
      schema: StructType,
      rows: Seq[Row],
      instanceSpace: Option[String]): Either[CdfSparkException, Vector[InstanceDeletionRequest]] =
    rows.toVector.traverse { row =>
      for {
        spaceExtId <- extractSpaceOrDefault(schema, row, instanceSpace)
        extId <- extractExternalId(schema, row)
      } yield
        EdgeDeletionRequest(
          space = spaceExtId,
          externalId = extId
        )
    }

  private def createEdgeWriteData(
      schema: StructType,
      source: Option[SourceReference],
      propertyDefMap: Map[String, ViewPropertyDefinition],
      rows: Seq[Row],
      instanceSpace: Option[String],
      ignoreNullFields: Boolean): Either[CdfSparkException, Vector[EdgeWrite]] =
    rows.toVector.traverse { row =>
      for {
        space <- extractSpaceOrDefault(schema, row, instanceSpace)
        extId <- extractExternalId(schema, row)
        edgeType <- extractEdgeTypeDirectRelation(schema, instanceSpace.orElse(Some(space)), row)
        startNode <- extractEdgeStartNodeDirectRelation(schema, instanceSpace.orElse(Some(space)), row)
        endNode <- extractEdgeEndNodeDirectRelation(schema, instanceSpace.orElse(Some(space)), row)
        props <- extractInstancePropertyValues(
          propertyDefMap,
          schema,
          instanceSpace.orElse(Some(space)),
          ignoreNullFields,
          row)
      } yield
        EdgeWrite(
          `type` = edgeType,
          space = space,
          externalId = extId,
          startNode = startNode,
          endNode = endNode,
          sources = source.map(
            src =>
              Seq(
                EdgeOrNodeData(
                  source = src,
                  properties = Some(props.toMap)
                )
            ))
        )
    }

  private def createNodeOrEdgeWriteData(
      externalId: String,
      instanceSpace: String,
      source: Option[SourceReference],
      nodeTypeDirectRelation: Option[DirectRelationReference],
      edgeTypeDirectRelation: Option[DirectRelationReference],
      startNodeRelation: Option[DirectRelationReference],
      endNodeRelation: Option[DirectRelationReference],
      props: Vector[(String, Option[InstancePropertyValue])],
      row: Row): Either[CdfSparkException, NodeOrEdgeCreate] =
    (edgeTypeDirectRelation, startNodeRelation, endNodeRelation) match {
      case (Some(edgeType), Some(startNode), Some(endNode)) =>
        Right(
          EdgeWrite(
            `type` = edgeType,
            space = instanceSpace,
            externalId = externalId,
            startNode = startNode,
            endNode = endNode,
            sources = source.map(
              src =>
                Seq(
                  EdgeOrNodeData(
                    source = src,
                    properties = Some(props.toMap)
                  )
              ))
          )
        )
      case (_, None, None) =>
        Right(
          NodeWrite(
            space = instanceSpace,
            externalId = externalId,
            sources = source.map(
              src =>
                Seq(
                  EdgeOrNodeData(
                    source = src,
                    properties = Some(props.toMap)
                  )
              )),
            `type` = nodeTypeDirectRelation
          )
        )
      case _ =>
        val relationRefNames = Vector(
          edgeTypeDirectRelation.map(_ => "'type'"),
          startNodeRelation.map(_ => "'startNode'"),
          endNodeRelation.map(_ => "'endNode'")
        ).flatten
        Left(new CdfSparkException(s"""
          |Fields 'type', 'externalId', 'startNode' & 'endNode' fields are required to create an Edge.
          |Field 'externalId' is required to create a Node
          |Only found: 'externalId', ${relationRefNames.mkString(", ")}
          |in data row: ${rowToString(row)}
          |""".stripMargin))
    }

  private def createNodeWriteData(
      schema: StructType,
      source: Option[SourceReference],
      propertyDefMap: Map[String, ViewPropertyDefinition],
      rows: Seq[Row],
      instanceSpace: Option[String],
      ignoreNullFields: Boolean): Either[CdfSparkException, Vector[NodeWrite]] =
    rows.toVector.traverse { row =>
      for {
        space <- extractSpaceOrDefault(schema, row, instanceSpace)
        externalId <- extractExternalId(schema, row)
        props <- extractInstancePropertyValues(
          propertyDefMap,
          schema,
          instanceSpace.orElse(Some(space)),
          ignoreNullFields,
          row)
      } yield
        NodeWrite(
          space = space,
          externalId = externalId,
          sources = source.map(
            src =>
              Seq(
                EdgeOrNodeData(
                  source = src,
                  properties = Some(props.toMap)
                )
            )),
          `type` = extractNodeTypeDirectRelation(schema, instanceSpace.orElse(Some(space)), row).toOption
        )
    }

  private def createConnectionInstanceWriteData(
      schema: StructType,
      edgeType: DirectRelationReference,
      rows: Seq[Row],
      instanceSpace: Option[String]): Either[CdfSparkException, Vector[EdgeWrite]] =
    rows.toVector.traverse { row =>
      for {
        space <- extractSpaceOrDefault(schema, row, instanceSpace)
        extId <- extractExternalId(schema, row)
        startNode <- extractEdgeStartNodeDirectRelation(schema, instanceSpace.orElse(Some(space)), row)
        endNode <- extractEdgeEndNodeDirectRelation(schema, instanceSpace.orElse(Some(space)), row)
      } yield
        EdgeWrite(
          `type` = edgeType,
          space = space,
          externalId = extId,
          startNode = startNode,
          endNode = endNode,
          sources = None
        )
    }

  private def extractExternalId(schema: StructType, row: Row): Either[CdfSparkException, String] =
    Try {
      Option(row.get(schema.fieldIndex("externalId")))
    } match {
      case Success(Some(externalId)) => Right(String.valueOf(externalId))
      case Success(None) =>
        Left(
          new CdfSparkException(
            s"""
               |'externalId' cannot be null
               |in data row: ${rowToString(row)}
               |""".stripMargin
          ))
      case Failure(err) =>
        Left(new CdfSparkException(s"""
                                      |Couldn't find required string property 'externalId': ${err.getMessage}
                                      |in data row: ${rowToString(row)}
                                      |""".stripMargin))
    }

  private def extractSpace(schema: StructType, row: Row): Either[CdfSparkException, String] =
    Try {
      Option(row.get(schema.fieldIndex("space")))
    } match {
      case Success(Some(space)) => Right(String.valueOf(space))
      case Success(None) =>
        Left(
          new CdfSparkIllegalArgumentException(
            s"""
               |'space' cannot be null
               |in data row: ${rowToString(row)}
               |""".stripMargin
          ))
      case Failure(err) =>
        Left(new CdfSparkException(s"""
                                      |Couldn't find required string property 'space': ${err.getMessage}
                                      |in data row: ${rowToString(row)}
                                      |""".stripMargin))
    }

  private def extractNodeTypeDirectRelation(
      schema: StructType,
      instanceSpace: Option[String],
      row: Row): Either[CdfSparkException, DirectRelationReference] =
    extractDirectRelation("_type", "Node type", schema, instanceSpace, row)

  //For edge we support using "type" as an alias for "_type" for legacy reasons
  private def extractEdgeTypeDirectRelation(
      schema: StructType,
      instanceSpace: Option[String],
      row: Row): Either[CdfSparkException, DirectRelationReference] =
    extractDirectRelation("_type", "Edge type", schema, instanceSpace, row) match {
      case right @ Right(_) => right
      case _ => extractDirectRelation("type", "Edge type", schema, instanceSpace, row)
    }

  private def extractEdgeStartNodeDirectRelation(
      schema: StructType,
      defaultSpace: Option[String],
      row: Row): Either[CdfSparkException, DirectRelationReference] =
    extractDirectRelation("startNode", "Edge start node", schema, defaultSpace, row)

  private def extractEdgeEndNodeDirectRelation(
      schema: StructType,
      defaultSpace: Option[String],
      row: Row): Either[CdfSparkException, DirectRelationReference] =
    extractDirectRelation("endNode", "Edge end node", schema, defaultSpace, row)

  private def extractDirectRelationReferenceFromPropertyStruct(
      propertyName: String,
      descriptiveName: String,
      defaultSpace: Option[String],
      struct: Row): Either[CdfSparkException, DirectRelationReference] = {
    val space = Try(Option(struct.getAs[Any]("space")))
      .orElse(Try(Option(struct.getAs[Any]("spaceExternalId")))) // just in case of fdm v2 utils are used
      .getOrElse(None)
      .orElse(defaultSpace)
    val externalId = Option(struct.getAs[Any]("externalId"))
    (space, externalId) match {
      case (Some(s), Some(e)) =>
        Right(DirectRelationReference(space = String.valueOf(s), externalId = String.valueOf(e)))
      case (_, None) => Left(new CdfSparkException(s"""
        |'$propertyName' ($descriptiveName) cannot contain null values.
        |Please verify that 'externalId' values are not null for '$propertyName'
        |in data row: ${rowToString(struct)}
        |""".stripMargin))
      case (None, _) => Left(new CdfSparkException(s"""
        |'$propertyName' ($descriptiveName) cannot contain null values.
        |Please verify that 'space' values are not null for '$propertyName'
        |in data row: ${rowToString(struct)}
        |""".stripMargin))
    }
  }

  private def extractDirectRelation(
      propertyName: String,
      descriptiveName: String,
      schema: StructType,
      defaultSpace: Option[String],
      row: Row): Either[CdfSparkException, DirectRelationReference] =
    Try {
      val struct = row.getStruct(schema.fieldIndex(propertyName))
      extractDirectRelationReferenceFromPropertyStruct(
        propertyName,
        descriptiveName,
        defaultSpace,
        struct)
    } match {
      case Success(relation) => relation
      case Failure(err) =>
        Left(new CdfSparkException(s"""
            |Could not find required property '$propertyName'
            |'$propertyName' ($descriptiveName) should be a
            | 'StructType' with 'space' & 'externalId' properties: ${err.getMessage}
            |in data row: ${rowToString(row)}
            |""".stripMargin))
    }

  private[spark] def extractInstancePropertyValue(
      propType: DataType,
      value: InstancePropertyValue): Any =
    (propType, value) match {
      case (StringType, InstancePropertyValue.Date(v)) => v.toString
      case (StringType, InstancePropertyValue.Timestamp(v)) => v.toString
      case (StringType, InstancePropertyValue.Enum(v)) => v
      case (ArrayType(StringType, _), InstancePropertyValue.TimestampList(v)) => v.map(_.toString)
      case (ArrayType(StringType, _), InstancePropertyValue.DateList(v)) => v.map(_.toString)
      case (IntegerType, InstancePropertyValue.Float64(v)) => v.toInt
      case (IntegerType, InstancePropertyValue.Int64(v)) => v.toInt
      case (IntegerType, InstancePropertyValue.Float32(v)) => v.toInt
      case (LongType, InstancePropertyValue.Int32(v)) => v.toLong
      case (LongType, InstancePropertyValue.Float32(v)) => v.toLong
      case (LongType, InstancePropertyValue.Float64(v)) => v.toLong
      case (DoubleType, InstancePropertyValue.Int32(v)) => v.toDouble
      case (DoubleType, InstancePropertyValue.Int64(v)) => v.toDouble
      case (DoubleType, InstancePropertyValue.Float32(v)) => v.toDouble
      case (FloatType, InstancePropertyValue.Float64(v)) => v.toFloat
      case (FloatType, InstancePropertyValue.Int32(v)) => v.toFloat
      case (FloatType, InstancePropertyValue.Int64(v)) => v.toFloat
      case (ArrayType(IntegerType, _), InstancePropertyValue.Float64List(v)) => v.map(_.toInt)
      case (ArrayType(IntegerType, _), InstancePropertyValue.Int64List(v)) => v.map(_.toInt)
      case (ArrayType(IntegerType, _), InstancePropertyValue.Float32List(v)) => v.map(_.toInt)
      case (ArrayType(LongType, _), InstancePropertyValue.Int32List(v)) => v.map(_.toLong)
      case (ArrayType(LongType, _), InstancePropertyValue.Float32List(v)) => v.map(_.toLong)
      case (ArrayType(LongType, _), InstancePropertyValue.Float64List(v)) => v.map(_.toLong)
      case (ArrayType(DoubleType, _), InstancePropertyValue.Int32List(v)) => v.map(_.toDouble)
      case (ArrayType(DoubleType, _), InstancePropertyValue.Int64List(v)) => v.map(_.toDouble)
      case (ArrayType(DoubleType, _), InstancePropertyValue.Float32List(v)) => v.map(_.toDouble)
      case (ArrayType(FloatType, _), InstancePropertyValue.Float64List(v)) => v.map(_.toFloat)
      case (ArrayType(FloatType, _), InstancePropertyValue.Int32List(v)) => v.map(_.toFloat)
      case (ArrayType(FloatType, _), InstancePropertyValue.Int64List(v)) => v.map(_.toFloat)
      case (_, InstancePropertyValue.Int64(v)) => v
      case (_, InstancePropertyValue.Float64(v)) => v
      case (_, InstancePropertyValue.Float32(v)) => v
      case (_, InstancePropertyValue.Int32(value)) => value
      case (_, InstancePropertyValue.Int32List(value)) => value
      case (_, InstancePropertyValue.Int64List(value)) => value
      case (_, InstancePropertyValue.Float32List(value)) => value
      case (_, InstancePropertyValue.Float64List(value)) => value
      case (_, InstancePropertyValue.String(value)) => value
      case (_, InstancePropertyValue.Enum(value)) => value
      case (_, InstancePropertyValue.Boolean(value)) => value
      case (_, InstancePropertyValue.Date(value)) => java.sql.Date.valueOf(value)
      case (_, InstancePropertyValue.Timestamp(value)) => java.sql.Timestamp.from(value.toInstant)
      case (_, InstancePropertyValue.Object(value)) => value.noSpaces
      case (_, InstancePropertyValue.ViewDirectNodeRelation(value)) =>
        value.map(r => Array(r.space, r.externalId)).orNull
      case (_, InstancePropertyValue.StringList(value)) => value
      case (_, InstancePropertyValue.BooleanList(value)) => value
      case (_, InstancePropertyValue.DateList(value)) => value.map(v => java.sql.Date.valueOf(v))
      case (_, InstancePropertyValue.TimestampList(value)) =>
        value.map(v => java.sql.Timestamp.from(v.toInstant))
      case (_, InstancePropertyValue.ObjectList(value)) => value.map(_.noSpaces)
      case (_, InstancePropertyValue.TimeSeriesReference(value)) => value
      case (_, InstancePropertyValue.FileReference(value)) => value
      case (_, InstancePropertyValue.SequenceReference(value)) => value
      case (_, InstancePropertyValue.TimeSeriesReferenceList(value)) => value
      case (_, InstancePropertyValue.FileReferenceList(value)) => value
      case (_, InstancePropertyValue.SequenceReferenceList(value)) => value
      case (_, InstancePropertyValue.ViewDirectNodeRelationList(value)) =>
        value.map(r => Array(r.space, r.externalId)).toArray
    }

  private def extractInstancePropertyValues(
      propertyDefMap: Map[String, ViewPropertyDefinition],
      schema: StructType,
      instanceSpace: Option[String],
      ignoreNullFields: Boolean,
      row: Row): Either[CdfSparkException, Vector[(String, Option[InstancePropertyValue])]] =
    propertyDefMap.toVector.flatTraverse {
      case (propName, propDef) =>
        propertyDefinitionToInstancePropertyValue(row, schema, propName, propDef, instanceSpace).map {
          case FieldSpecified(t) => Vector(propName -> Some(t))
          case FieldNull =>
            if (ignoreNullFields) {
              Vector.empty
            } else {
              Vector(propName -> None)
            }
          case FieldNotSpecified => Vector.empty
        }
    }

  private def validateSourceSchema(
      source: Option[SourceReference],
      schema: StructType,
      propertyDefMap: Map[String, ViewPropertyDefinition]): Either[CdfSparkException, Boolean] =
    source match {
      case Some(_) =>
        validateRowFieldsWithPropertyDefinitions(schema, propertyDefMap)
      case None =>
        Right(true)
    }

  private def validateRowFieldsWithPropertyDefinitions(
      schema: StructType,
      propertyDefMap: Map[String, ViewPropertyDefinition]): Either[CdfSparkException, Boolean] = {

    val (_, propsMissingInSchema) = propertyDefMap.partition {
      case (propName, _) => Try(schema.fieldIndex(propName)).isSuccess
    }
    val (_, nonNullablePropsMissingInSchema) =
      propsMissingInSchema.partition {
        case (_, corePropDef: ViewCorePropertyDefinition) => corePropDef.nullable.getOrElse(true)
        case (_, _: ConnectionDefinition) => true
      }

    if (nonNullablePropsMissingInSchema.nonEmpty) {
      val propsAsStr = nonNullablePropsMissingInSchema.keys.mkString(", ")
      Left(new CdfSparkException(s"Could not find required properties: [$propsAsStr]"))
    } else {
      Right(true)
    }
  }

  private def propertyDefinitionToInstancePropertyValue(
      row: Row,
      schema: StructType,
      propertyName: String,
      propDef: ViewPropertyDefinition,
      instanceSpace: Option[String]): Either[CdfSparkException, OptionalField[InstancePropertyValue]] = {
    val instancePropertyValueResult = propDef match {
      case corePropDef: PropertyDefinition.ViewCorePropertyDefinition =>
        corePropDef.`type` match {
          case t: ListablePropertyType if t.isList =>
            toInstancePropertyValueOfList(row, schema, propertyName, corePropDef, instanceSpace)
          case _ =>
            toInstancePropertyValueOfNonList(row, schema, propertyName, corePropDef, instanceSpace)
        }
      case _: PropertyDefinition.ConnectionDefinition =>
        lookupFieldInRow(row, schema, propertyName, nullable = true) { _ =>
          extractDirectRelation(propertyName, "Connection Reference", schema, instanceSpace, row)
            .map(_.asJson)
            .map(InstancePropertyValue.Object)
        }
    }

    instancePropertyValueResult.leftMap {
      case e: CdfSparkException =>
        new CdfSparkException(
          s"""
             |${e.getMessage}
             |for data row: ${rowToString(row)}
             |""".stripMargin
        )
      case e: Throwable =>
        new CdfSparkException(
          s"""
             |Error parsing value of field '$propertyName': ${e.getMessage}
             |for data row: ${rowToString(row)}
             |""".stripMargin
        )
    }
  }

  private val timezoneId: ZoneId = ZoneId.of("UTC")

  private def lookupFieldInRow(row: Row, schema: StructType, propertyName: String, nullable: Boolean)(
      get: => Int => Either[Throwable, InstancePropertyValue])
    : Either[Throwable, OptionalField[InstancePropertyValue]] =
    Try(schema.fieldIndex(propertyName)) match {
      case Failure(_) => Right(FieldNotSpecified)
      case Success(i) if i >= row.length || i < 0 => Right(FieldNotSpecified)
      case Success(i) if row.isNullAt(i) =>
        if (nullable) {
          Right(FieldNull)
        } else {
          Left(new CdfSparkException(s"'$propertyName' cannot be null"))
        }
      case Success(i) => get(i).map(FieldSpecified(_))
    }

  private def getListPropAsSeq[T](propertyName: String, row: Row, index: Integer): Seq[T] =
    Try(row.getSeq[T](index)) match {
      case Success(x) => x
      case Failure(_) =>
        Try(row.getAs[Array[T]](index).toSeq) match {
          case Success(x) => x
          case Failure(err) =>
            throw new CdfSparkException(
              f"""Could not deserialize property $propertyName as an array of the expected type""",
              err)
        }
    }

  private def toInstancePropertyValueOfList(
      row: Row,
      schema: StructType,
      propertyName: String,
      propDef: CorePropertyDefinition,
      instanceSpace: Option[String]
  ): Either[Throwable, OptionalField[InstancePropertyValue]] =
    lookupFieldInRow(row, schema, propertyName, propDef.nullable.getOrElse(true)) { i =>
      propDef.`type` match {
        case _: DirectNodeRelationProperty =>
          val structSeq = getListPropAsSeq[Row](propertyName, row, i)
          tryAsDirectNodeRelationList(structSeq, propertyName, instanceSpace)
            .map(InstancePropertyValue.ViewDirectNodeRelationList)
        case _: TextProperty =>
          Try({
            val strSeq = getListPropAsSeq[Any](propertyName, row, i).map(String.valueOf)
            InstancePropertyValue.StringList(skipNulls(strSeq))
          }).toEither
        case _ @PrimitiveProperty(PrimitivePropType.Boolean, _) =>
          Try({
            val boolSeq = getListPropAsSeq[Boolean](propertyName, row, i)
            InstancePropertyValue.BooleanList(boolSeq)
          }).toEither
        case _ @PrimitiveProperty(PrimitivePropType.Float32, _) =>
          val floatSeq = getListPropAsSeq[Any](propertyName, row, i)
          tryConvertNumberSeq(floatSeq, propertyName, "Float", safeConvertToFloat)
            .map(InstancePropertyValue.Float32List)
        case _ @PrimitiveProperty(PrimitivePropType.Float64, _) =>
          val doubleSeq = getListPropAsSeq[Any](propertyName, row, i)
          tryConvertNumberSeq(doubleSeq, propertyName, "Double", safeConvertToDouble)
            .map(InstancePropertyValue.Float64List)
        case _ @PrimitiveProperty(PrimitivePropType.Int32, _) =>
          val intSeq = getListPropAsSeq[Any](propertyName, row, i)
          tryConvertNumberSeq(intSeq, propertyName, "Int", safeConvertToInt)
            .map(InstancePropertyValue.Int32List)
        case _ @PrimitiveProperty(PrimitivePropType.Int64, _) =>
          val longSeq = getListPropAsSeq[Any](propertyName, row, i)
          tryConvertNumberSeq(longSeq, propertyName, "Long", safeConvertToLong)
            .map(InstancePropertyValue.Int64List)
        case _ @PrimitiveProperty(PrimitivePropType.Timestamp, _) =>
          val tsSeq = getListPropAsSeq[Any](propertyName, row, i)
          tryAsTimestamps(tsSeq, propertyName).map(InstancePropertyValue.TimestampList)
        case _ @PrimitiveProperty(PrimitivePropType.Date, _) =>
          val dateSeq = getListPropAsSeq[Any](propertyName, row, i)
          tryAsDates(dateSeq, propertyName).map(InstancePropertyValue.DateList)
        case _ @PrimitiveProperty(PrimitivePropType.Json, _) =>
          val strSeq = getListPropAsSeq[String](propertyName, row, i)
          skipNulls(strSeq).toVector
            .traverse(io.circe.parser.parse)
            .map(InstancePropertyValue.ObjectList.apply)
            .leftMap(e =>
              new CdfSparkException(
                s"Error parsing value of field '$propertyName' as a list of json objects: ${e.getMessage}"))
        case _: TimeSeriesReference =>
          val strSeq = getListPropAsSeq[Any](propertyName, row, i)
          Try(InstancePropertyValue.TimeSeriesReferenceList(skipNulls(strSeq).map(String.valueOf))).toEither
        case _: FileReference =>
          val strSeq = getListPropAsSeq[Any](propertyName, row, i)
          Try(InstancePropertyValue.FileReferenceList(skipNulls(strSeq).map(String.valueOf))).toEither
        case _: SequenceReference =>
          val strSeq = getListPropAsSeq[Any](propertyName, row, i)
          Try(InstancePropertyValue.SequenceReferenceList(skipNulls(strSeq).map(String.valueOf))).toEither
        case t => Left(new CdfSparkException(s"Unhandled list type: ${t.toString}"))
      }
    }

  private def toInstancePropertyValueOfNonList(
      row: Row,
      schema: StructType,
      propertyName: String,
      propDef: CorePropertyDefinition,
      instanceSpace: Option[String]): Either[Throwable, OptionalField[InstancePropertyValue]] =
    lookupFieldInRow(row, schema, propertyName, propDef.nullable.getOrElse(true)) { i =>
      propDef.`type` match {
        case _: DirectNodeRelationProperty =>
          extractDirectRelation(propertyName, "Direct Node Relation", schema, instanceSpace, row)
            .map(directRelationReference =>
              InstancePropertyValue.ViewDirectNodeRelation(Some(directRelationReference)))
        case _: EnumProperty =>
          Try(InstancePropertyValue.Enum(String.valueOf(row.get(i)))).toEither
        case _: TextProperty =>
          Try(InstancePropertyValue.String(String.valueOf(row.get(i)))).toEither
        case _ @PrimitiveProperty(PrimitivePropType.Boolean, _) =>
          Try(InstancePropertyValue.Boolean(row.getBoolean(i))).toEither
        case _ @PrimitiveProperty(PrimitivePropType.Float32, _) =>
          tryConvertNumber(row.get(i), propertyName, "Float", safeConvertToFloat)
            .map(InstancePropertyValue.Float32)
        case _ @PrimitiveProperty(PrimitivePropType.Float64, _) =>
          tryConvertNumber(row.get(i), propertyName, "Double", safeConvertToDouble)
            .map(InstancePropertyValue.Float64)
        case _ @PrimitiveProperty(PrimitivePropType.Int32, _) =>
          tryConvertNumber(row.get(i), propertyName, "Int", safeConvertToInt)
            .map(InstancePropertyValue.Int32)
        case _ @PrimitiveProperty(PrimitivePropType.Int64, _) =>
          tryConvertNumber(row.get(i), propertyName, "Long", safeConvertToLong)
            .map(InstancePropertyValue.Int64)
        case _ @PrimitiveProperty(PrimitivePropType.Timestamp, _) =>
          tryAsTimestamp(row.get(i), propertyName).map(InstancePropertyValue.Timestamp.apply)
        case _ @PrimitiveProperty(PrimitivePropType.Date, _) =>
          tryAsDate(row.get(i), propertyName).map(InstancePropertyValue.Date.apply)
        case _ @PrimitiveProperty(PrimitivePropType.Json, _) =>
          io.circe.parser
            .parse(row
              .getString(i))
            .map(InstancePropertyValue.Object.apply)
            .leftMap(e =>
              new CdfSparkException(
                s"Error parsing value of field '$propertyName' as a json object: ${e.getMessage}"))
        case _: TimeSeriesReference =>
          Try(InstancePropertyValue.TimeSeriesReference(String.valueOf(row.get(i)))).toEither
        case _: FileReference =>
          Try(InstancePropertyValue.FileReference(String.valueOf(row.get(i)))).toEither
        case _: SequenceReference =>
          Try(InstancePropertyValue.SequenceReference(String.valueOf(row.get(i)))).toEither
        case t => Left(new CdfSparkException(s"Unhandled non-list type: ${t.toString}"))
      }
    }

  private def safeConvertToLong(n: BigDecimal): Long =
    if (n.isValidLong) {
      n.longValue
    } else {
      throw new IllegalArgumentException(s"'${String.valueOf(n)}' is not a valid Long")
    }
  private def safeConvertToInt(n: BigDecimal): Int =
    if (n.isValidInt) {
      n.intValue
    } else {
      throw new IllegalArgumentException(s"'${String.valueOf(n)}' is not a valid Int")
    }
  private def safeConvertToDouble(n: BigDecimal): Double =
    if (n.isDecimalDouble) {
      n.doubleValue
    } else {
      throw new IllegalArgumentException(s"'${String.valueOf(n)}' is not a valid Double")
    }
  private def safeConvertToFloat(n: BigDecimal): Float =
    if (n.isDecimalFloat) {
      n.floatValue
    } else {
      throw new IllegalArgumentException(s"'${String.valueOf(n)}' is not a valid Float")
    }

  private def tryConvertNumber[T](
      n: Any,
      propertyName: String,
      expectedType: String,
      safeConvert: (BigDecimal) => T
  ): Either[CdfSparkException, T] =
    Try {
      val asBigDecimal = BigDecimal(String.valueOf(n))
      safeConvert(asBigDecimal)
    }.toEither
      .leftMap(exception =>
        new CdfSparkException(
          s"""Error parsing value for field '$propertyName'.
                                 |Expecting a $expectedType but found '${String.valueOf(n)}'
                                 |""".stripMargin,
          exception
      ))

  private def tryConvertNumberSeq[T](
      ns: Seq[Any],
      propertyName: String,
      expectedType: String,
      safeConvert: (BigDecimal) => T): Either[CdfSparkException, Seq[T]] =
    Try {
      skipNulls(ns).map { n =>
        val asBigDecimal = BigDecimal(String.valueOf(n))
        safeConvert(asBigDecimal)
      }
    }.toEither
      .leftMap(exception => {
        val seqAsStr = ns.map(String.valueOf).mkString(",")
        new CdfSparkException(
          s"""Error parsing value for field '$propertyName'.
                                 |Expecting a Array[$expectedType] but found '[$seqAsStr]'
                                 |""".stripMargin,
          exception
        )
      })

  private def tryAsDirectNodeRelationList(
      value: Seq[Row],
      propertyName: String,
      instanceSpace: Option[String]): Either[CdfSparkException, Vector[DirectRelationReference]] =
    skipNulls(value).toVector
      .traverse(extractDirectRelations(propertyName, "Direct Node Relation", instanceSpace, _))

  private def extractDirectRelations(
      propertyName: String,
      descriptiveName: String,
      instanceSpace: Option[String],
      row: Row): Either[CdfSparkException, DirectRelationReference] =
    Try {
      extractDirectRelationReferenceFromPropertyStruct(propertyName, descriptiveName, instanceSpace, row)
    } match {
      case Success(relation) => relation
      case Failure(err) =>
        Left(new CdfSparkException(s"""
                                      |Could not find required property '$propertyName'
                                      |'$propertyName' ($descriptiveName) should be a
                                      | 'StructType' with 'space' & 'externalId' properties: ${err.getMessage}
                                      |in data row: ${rowToString(row)}
                                      |""".stripMargin))
    }

  private def tryAsDate(value: Any, propertyName: String): Either[CdfSparkException, LocalDate] =
    Try(value.asInstanceOf[java.sql.Date].toLocalDate)
      .orElse(Try(LocalDate.parse(String.valueOf(value))))
      .toEither
      .orElse(tryAsTimestamp(value, propertyName).map(_.toLocalDate))
      .leftMap { e =>
        new CdfSparkException(
          s"""Error parsing value of field '$propertyName' as a date: ${e.getMessage}""".stripMargin)
      }

  private def tryAsDates(
      value: Seq[Any],
      propertyName: String): Either[CdfSparkException, Vector[LocalDate]] =
    skipNulls(value).toVector.traverse(tryAsDate(_, propertyName)).leftMap { e =>
      new CdfSparkException(
        s"""Error parsing value of field '$propertyName' as an array of dates: ${e.getMessage}""".stripMargin)
    }

  private def tryAsTimestamp(
      value: Any,
      propertyName: String): Either[CdfSparkException, ZonedDateTime] =
    Try(
      ZonedDateTime
        .ofLocal(value.asInstanceOf[java.sql.Timestamp].toLocalDateTime, timezoneId, ZoneOffset.UTC))
      .orElse(Try(ZonedDateTime.parse(String.valueOf(value))))
      .orElse(Try(LocalDateTime.parse(String.valueOf(value)).atZone(timezoneId)))
      .toEither
      .leftMap { e =>
        new CdfSparkException(
          s"""Error parsing value of field '$propertyName' as a timestamp: ${e.getMessage}""".stripMargin)
      }

  private def tryAsTimestamps(
      value: Seq[Any],
      propertyName: String): Either[CdfSparkException, Vector[ZonedDateTime]] =
    skipNulls(value).toVector.traverse(tryAsTimestamp(_, propertyName)).leftMap { e =>
      new CdfSparkException(
        s"""Error parsing value of field '$propertyName' as an array of timestamps: ${e.getMessage}""".stripMargin)
    }

  private def extractSpaceOrDefault(schema: StructType, row: Row, defaultSpace: Option[String]) =
    defaultSpace.map(Right(_)).getOrElse(extractSpace(schema, row)).leftMap { e =>
      new CdfSparkIllegalArgumentException(
        s"""
           |There's no 'instanceSpace' specified to be used as default space and could not extract 'space' from data.
           | If the intention is to not use a default space then please make sure the data is correct.
           | ${e.getMessage}
           |""".stripMargin
      )
    }

  private def skipNulls[T](seq: Seq[T]): Seq[T] =
    seq.filter(_ != null)

  private def rowToString(row: Row): String =
    Try(row.json).getOrElse(row.mkString(", "))

  private[spark] def toAndFilter(filters: Vector[FilterDefinition]): Option[FilterDefinition] =
    filters match {
      case Vector() => None
      case Vector(single) => Some(single)
      case multiple => Some(FilterDefinition.And(multiple))
    }
}
