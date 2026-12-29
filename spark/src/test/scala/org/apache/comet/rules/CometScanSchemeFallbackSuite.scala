/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.comet.rules

import java.io.File
import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong
import javax.tools.ToolProvider

import scala.util.Random

import org.apache.commons.io.FileUtils
import org.apache.iceberg.{DataFiles, FileFormat, HasTableOperations, Table}
import org.apache.iceberg.hadoop.HadoopTableOperations
import org.apache.iceberg.io.FileIO
import org.apache.spark.SparkConf
import org.apache.spark.paths.SparkPath
import org.apache.spark.sql.{CometTestBase, SaveMode}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.comet.{CometBatchScanExec, CometIcebergNativeScanExec, CometIcebergWriteExec, CometScanExec, CometScanUtils}
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.datasources.{FilePartition, PartitionedFile}
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.internal.SQLConf

import org.apache.comet.{CometConf, CometExplainInfo, CometIcebergTestBase, ExtendedExplainInfo, NativeBase}
import org.apache.comet.hadoop.fs.{FakeAbfsFileSystem, FakeHdfsAuthorityFileSystem, FakeHDFSFileSystem, FakeHdfsSchemeFileSystem, FakeWasbSchemeFileSystem, FakeWasbsSchemeFileSystem}
import org.apache.comet.iceberg.{IcebergReflection, IcebergStorageSchemes}
import org.apache.comet.objectstore.NativeConfig

/**
 * Comet's native readers go through object_store, which understands a fixed set of URL schemes. A
 * custom Hadoop FileSystem scheme object_store can't parse (`fake://`) must NOT be claimed -- it
 * would fail at execution with "Unable to recognise URL". This suite applies `CometScanRule` to
 * the physical plan and asserts fallback (no execution), and unit-tests the two scheme gates
 * directly: `isNativelyReadableScheme` (Parquet) and `isIcebergReadableScheme` (Iceberg).
 * S3-compliant alias schemes like `blob` are opt-in via `fs.comet.s3Compliant.schemes`, and the
 * native probe is cached per probe URL so an authorityless URL can't poison the authority-bearing
 * form of the same scheme.
 */
class CometScanSchemeFallbackSuite extends CometTestBase with CometIcebergTestBase {

  private var fakeRootDir: File = _

  override protected def sparkConf: SparkConf = {
    val conf = super.sparkConf
    conf.set("spark.hadoop.fs.fake.impl", "org.apache.comet.hadoop.fs.FakeHDFSFileSystem")
    // Back the `hdfs` scheme with a local FS so we can exercise an `hdfs://` path without a live
    // cluster. `hdfs` is natively readable by default, so this scan must be CLAIMED, not declined.
    conf.set("spark.hadoop.fs.hdfs.impl", "org.apache.comet.hadoop.fs.FakeHdfsSchemeFileSystem")
    conf.set("spark.hadoop.fs.defaultFS", FakeHDFSFileSystem.PREFIX)
    // Back `wasb` with a local FS so an Iceberg table can live under a `wasb://` warehouse. The
    // native Iceberg storage factory has no arm for it, so that scan must be DECLINED, not claimed.
    conf.set("spark.hadoop.fs.wasb.impl", classOf[FakeWasbSchemeFileSystem].getName)
    conf.set("spark.hadoop.fs.wasbs.impl", classOf[FakeWasbsSchemeFileSystem].getName)
    // Back `abfss` with a local FS so an Iceberg table can live under an `abfss://` warehouse.
    conf.set("spark.hadoop.fs.abfss.impl", classOf[FakeAbfsFileSystem].getName)
    // Intentionally NOT setting CometConf.COMET_LIBHDFS_SCHEMES -- `fake` is not natively readable,
    // and `hdfs` must still be claimed by default (mirrors the native `is_hdfs_scheme` default).
    conf
  }

  override def beforeAll(): Unit = {
    fakeRootDir = Files.createTempDirectory(s"comet_scheme_${UUID.randomUUID().toString}").toFile
    super.beforeAll()
  }

  protected override def afterAll(): Unit = {
    if (fakeRootDir != null) FileUtils.deleteDirectory(fakeRootDir)
    super.afterAll()
  }

  test("native scan declines a filesystem scheme object_store can't read (fake://)") {
    val transformed = applyScanRule(writeParquet(FakeHDFSFileSystem.PREFIX))

    val cometScans = transformed.collect { case s: CometScanExec => s }
    val sparkScans = transformed.collect { case s: FileSourceScanExec => s }
    assert(
      cometScans.isEmpty,
      "`fake://` is not object_store-readable; the native scan must fall back to Spark, " +
        s"but Comet claimed it:\n$transformed")
    assert(
      sparkScans.size == 1,
      s"expected the scan to remain a Spark FileSourceScanExec:\n$transformed")
  }

  test("both gates: a configured s3-compliant scheme (minio) is admitted") {
    // Neither object_store-native nor in the Iceberg allowlist: declined absent config, admitted
    // on both paths once opted in. A `blob` alias behaves identically on the parquet gate (opt-in,
    // not object_store-native); its Iceberg-gate coverage is below and its end-to-end parquet
    // coverage is in ParquetReadFromS3Suite.
    val uri = new URI("minio://bucket/key.parquet")
    assert(!CometScanRule.isNativelyReadableScheme(uri, Set.empty))
    assert(!CometScanRule.isIcebergReadableScheme(uri, Set.empty))
    assert(CometScanRule.isNativelyReadableScheme(uri, Set("minio")))
    assert(CometScanRule.isIcebergReadableScheme(uri, Set("minio")))
  }

  test("parquet gate: authorityless URI first does not poison the authority-bearing form") {
    // ObjectStoreScheme::parse keys on (scheme, host-presence): `gs:///` (no host) is unrecognized,
    // `gs://bucket/` is. The cache is keyed on the probe URL, so probing the authorityless form
    // first must NOT poison the whole scheme (the old single-scheme key did).
    CometScanRule.isNativelyReadableScheme(new URI("gs:///key.parquet"), Set.empty)
    assert(
      CometScanRule.isNativelyReadableScheme(new URI("gs://bucket/key.parquet"), Set.empty),
      "gs://bucket/... must be admitted even after an authorityless gs:// URI was probed first")
  }

  test("iceberg gate: the JNI scheme list parser trims, lowercases and rejects a blank list") {
    assert(
      IcebergStorageSchemes.parse("file, S3,,s3a,", forWrite = false) == Set("file", "s3", "s3a"))
    // A loaded library publishes a fixed non-empty list, so a blank answer is a build bug and
    // must fail loudly rather than quietly disable every native Iceberg scan and write.
    Seq(("", false), (" , ", true), (null, false)).foreach { case (joined, forWrite) =>
      val path = if (forWrite) "write" else "read"
      val e = intercept[IllegalStateException](IcebergStorageSchemes.parse(joined, forWrite))
      assert(
        e.getMessage == s"Comet native library published no Iceberg $path scheme list",
        s"unexpected message for ${Option(joined)}: ${e.getMessage}")
    }
  }

  test("iceberg gate: an unloaded native library yields no schemes") {
    // Every caller sits behind `isCometLoaded`, so this answer never reaches a plan; it only
    // guarantees that nothing hand-maintained stands in for the native list.
    assert(IcebergStorageSchemes.load(forWrite = false, isLoaded = false) == Set.empty)
    assert(IcebergStorageSchemes.load(forWrite = true, isLoaded = false) == Set.empty)
  }

  test("iceberg gate: the scheme sets come from native and carry its mode-specific entries") {
    // The lazy sets must be what the JNI probe answers, not an empty set from a load that ran
    // before the library was ready. `oss` is read-only (no `oss.*` property forwarding for
    // writes) and `memory` is write-only (a fresh in-process store per FileIO, so a read finds
    // nothing); `wasbs` is read-only, and `wasb` and `gcs` have no storage factory arm at all.
    assume(NativeBase.isLoaded, "Comet native library not loaded")
    val read = IcebergStorageSchemes.read
    val write = IcebergStorageSchemes.write
    assert(read == IcebergStorageSchemes.parse(NativeBase.icebergStorageSchemes(false), false))
    assert(write == IcebergStorageSchemes.parse(NativeBase.icebergStorageSchemes(true), true))
    assert(read.nonEmpty, "native published no read schemes")
    assert(write.nonEmpty, "native published no write schemes")
    assert(read.contains("oss"), s"oss must be in the native read schemes ${read.toSeq.sorted}")
    assert(
      !write.contains("oss"),
      s"oss must not be in the native write schemes ${write.toSeq.sorted}")
    assert(
      write.contains("memory"),
      s"memory must be in the native write schemes ${write.toSeq.sorted}")
    assert(
      !read.contains("memory"),
      s"memory must not be in the native read schemes ${read.toSeq.sorted}")
    Seq("abfs", "abfss").foreach { scheme =>
      assert(
        read.contains(scheme),
        s"$scheme must be in the native read schemes ${read.toSeq.sorted}")
      assert(
        write.contains(scheme),
        s"$scheme must be in the native write schemes ${write.toSeq.sorted}")
    }
    assert(read.contains("wasbs") && !write.contains("wasbs"), s"wasbs: $read, $write")
    Seq("wasb", "gcs").foreach { scheme =>
      assert(
        !read.contains(scheme),
        s"$scheme must not be in the native read schemes ${read.toSeq.sorted}")
      assert(
        !write.contains(scheme),
        s"$scheme must not be in the native write schemes ${write.toSeq.sorted}")
    }
  }

  test("iceberg gate: builtin allowlist admitted, unbuildable schemes rejected") {
    // The Iceberg gate is the allowlist the native storage factory publishes over JNI. Narrower
    // than the Parquet gate: object_store recognizes http and `wasb`, but the native
    // Iceberg storage factory has no arm for them, so reject up-front rather than fail at
    // execution. `memory` is write-only (a fresh in-process store per FileIO holds no table), and
    // the built-in set matches verbatim because native opens a location by its raw scheme.
    Seq(
      "file:///tmp/key.parquet",
      "s3://bucket/key.parquet",
      "s3a://bucket/key.parquet",
      "gs://bucket/key.parquet",
      "oss://bucket/key.parquet",
      "abfs://container@acct.dfs.core.windows.net/key.parquet",
      "abfss://container@acct.dfs.core.windows.net/key.parquet",
      "wasbs://container@acct.blob.core.windows.net/key.parquet").foreach { u =>
      assert(
        CometScanRule.isIcebergReadableScheme(new URI(u), Set.empty),
        s"$u must be iceberg-readable; icebergReadableSchemes has regressed")
    }
    Seq(
      "memory:///key.parquet",
      "S3://bucket/key.parquet",
      "File:///tmp/key.parquet",
      "http://bucket.example.com/key.parquet",
      "https://bucket.example.com/key.parquet",
      "WASBS://container@acct.blob.core.windows.net/key.parquet",
      "wasb://container@acct/key.parquet").foreach { u =>
      assert(
        !CometScanRule.isIcebergReadableScheme(new URI(u), Set.empty),
        s"$u must not be iceberg-readable; storage_factory_for rejects it for reads")
    }
  }

  test("iceberg gate: an opt-in alias is matched verbatim, like the built-in schemes") {
    // Native opens an alias location as written and OpenDAL's S3 backend checks it against a
    // lowercase `scheme://bucket/` prefix, so a `BLOB://` location admitted here would only fail
    // at execution. The alias set is lowercase, so a scheme written any other way is declined.
    val schemes = Set("blob")
    assert(
      CometScanRule.isIcebergReadableScheme(new URI("blob://bucket/key.parquet"), schemes),
      "blob://bucket/... must be admitted once blob is opted in")
    Seq("BLOB://bucket/key.parquet", "Blob://bucket/key.parquet", "BLOB:///bucket/key.parquet")
      .foreach { u =>
        assert(
          !CometScanRule.isIcebergReadableScheme(new URI(u), schemes),
          s"$u must be declined: native opens the location as written and the S3 backend " +
            "rejects a scheme prefix that is not lowercase")
      }
    // The fallback reason names the lowercase alias, which is the form the scan would admit.
    assert(
      CometScanRule.icebergSupportedSchemesMessage(schemes).contains("blob"),
      "the supported-schemes message must list the opted-in alias in its admitted form")
  }

  test("parquet gate: an alias scan over two buckets is claimed") {
    // Native translates the alias settings for each bucket, so alias paths may span buckets.
    // Each bucket is an authority of a local-disk file system registered for `blob`.
    val aliasFileSystem = Seq(
      "fs.blob.impl" -> classOf[FakeHdfsAuthorityFileSystem].getName,
      "fs.blob.impl.disable.cache" -> "true",
      CometConf.COMET_S3_COMPLIANT_SCHEMES_KEY -> "blob")
    withSQLConf(aliasFileSystem: _*) {
      val pathA = s"blob://bucket-a${fakeRootDir.getAbsolutePath}/alias-a"
      val pathB = s"blob://bucket-b${fakeRootDir.getAbsolutePath}/alias-b"
      spark.range(0, 5).toDF("id").write.mode(SaveMode.Overwrite).parquet(pathA)
      spark.range(5, 10).toDF("id").write.mode(SaveMode.Overwrite).parquet(pathB)

      assert(claimedScans(spark.read.parquet(pathA)).size == 1)
      assert(
        claimedScans(spark.read.parquet(pathA, pathB)).size == 1,
        "an alias scan over two buckets must be claimed")
    }
  }

  test("parquet gate: object_store rejects an actual path with an illegal character") {
    // The scheme cache is path-independent, but a valid `file` scheme can carry a path object_store
    // rejects: a directory name with a newline surfaces as `%0A` and `Path::from_url_path` fails.
    // Native execution would hard-error, so the real path is probed separately.
    assert(
      CometScanRule.objectStoreAcceptsPath(new URI("file:///tmp/warehouse/data")),
      "an ordinary local path must be accepted by object_store")
    assert(
      !CometScanRule.objectStoreAcceptsPath(new URI("file:///tmp/dir%0A/data")),
      "a directory name containing a newline (%0A) must be rejected so the scan falls back")
  }

  test("iceberg gate: hostless alias promotes bucket from path; other hostless schemes decline") {
    // iceberg-rust opens files by their raw location. Host-bearing locations always work. Hostless
    // ones work ONLY for opt-in S3-compliant aliases, which the native reader opens by promoting
    // the bucket from the first path segment (BlobHostPromotingS3Storage).
    // `hasOpenableAuthority` is the predicate `validateIcebergFileScanTasks` applies per data and
    // delete file, once its scheme has cleared `isIcebergReadableScheme` (covered above).
    val schemes = Set("blob")
    def openable(location: String, s3Compliant: Set[String] = schemes): Boolean =
      CometScanRule.hasOpenableAuthority(new URI(location), s3Compliant)
    // Host-bearing: openable regardless of scheme family; `file`/schemeless need no host.
    assert(openable("s3://bucket/k.parquet"))
    assert(openable("blob://bucket/k.parquet"))
    assert(openable("file:///tmp/k.parquet"))
    assert(openable("/tmp/k.parquet"))
    // Hostless alias: openable -- the bucket is promoted from the first path segment.
    assert(
      openable("blob:///bucket/k.parquet"),
      "hostless blob:/// must be openable: native promotes the first path segment to the bucket")
    assert(
      openable("blob:/bucket/k.parquet"),
      "the opaque single-slash blob:/ form promotes the same way")
    // Hostless alias with no promotable bucket segment: declined (nothing to promote).
    assert(
      !openable("blob:///"),
      "a hostless alias URL with no bucket segment cannot be promoted")
    // Hostless non-alias: still declined; s3/s3a/gs/oss have no bucket-from-path promotion.
    assert(
      !openable("s3:///bucket/k.parquet"),
      "authorityless s3:/// has no host and no alias promotion")
    // blob not opted in: no promotion, so the hostless form is not openable either.
    assert(
      !openable("blob:///bucket/k.parquet", Set.empty),
      "without opt-in, blob gets no bucket promotion, so a hostless blob location is unopenable")
  }

  test("iceberg on abfss: claimed through HadoopFileIO, declined with an ABFS encryption key") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withTempIcebergDir { dir =>
      val warehouse = s"abfss://data@acct.dfs.core.windows.net${dir.getAbsolutePath}/warehouse"
      val icebergConfs = Seq(
        "spark.sql.catalog.abfs_catalog" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.abfs_catalog.type" -> "hadoop",
        "spark.sql.catalog.abfs_catalog.warehouse" -> warehouse,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true")
      withSQLConf(icebergConfs: _*) {
        spark.sql("CREATE TABLE abfs_catalog.db.t (id INT, name STRING) USING iceberg")
        try {
          withSQLConf(CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "false") {
            spark.sql("INSERT INTO abfs_catalog.db.t VALUES (1, 'Alice'), (2, 'Bob')")
          }
          // Planned only: executing would reach Azure. No ABFS authentication is configured, so
          // the scan is claimed and native would try a managed identity.
          withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
            val plan = spark.sql("SELECT * FROM abfs_catalog.db.t").queryExecution.executedPlan
            assert(
              plan.collect { case s: CometIcebergNativeScanExec => s }.nonEmpty,
              s"an abfss table read through HadoopFileIO must be claimed:\n$plan")
          }
        } finally {
          spark.sql("DROP TABLE abfs_catalog.db.t")
        }
      }

      // A customer-provided key the native storage cannot apply declines the scan and the write.
      val encryptionKey = "fs.azure.encryption.encoded.client-provided-key"
      withSQLConf(
        icebergConfs.map {
          case ("spark.sql.catalog.abfs_catalog", v) => "spark.sql.catalog.abfs_cpk" -> v
          case (k, v) if k.startsWith("spark.sql.catalog.abfs_catalog.") =>
            k.replace("abfs_catalog", "abfs_cpk") -> v
          case other => other
        } ++ Seq(
          encryptionKey -> "c2VjcmV0LWtleS0xMjM0NTY3ODkwMTIzNDU2Nzg5MDE=",
          CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> "true",
          CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> "true",
          CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true"): _*) {
        spark.sql("CREATE TABLE abfs_cpk.db.t (id INT, name STRING) USING iceberg")
        try {
          val insertPlans = capturePlans(spark) {
            spark.sql("INSERT INTO abfs_cpk.db.t VALUES (1, 'Alice'), (2, 'Bob')")
          }
          assert(
            insertPlans
              .flatMap(_.collectWithSubqueries { case w: CometIcebergWriteExec => w })
              .isEmpty,
            s"the write must fall back:\n${insertPlans.mkString("\n--\n")}")
          val writeReasons = insertPlans.flatMap(new ExtendedExplainInfo().getFallbackReasons)
          assert(
            writeReasons.exists(_.contains(encryptionKey)),
            s"the write must be declined for the encryption key, got: $writeReasons")

          val (_, cometPlan) = checkSparkAnswerAndFallbackReason(
            "SELECT * FROM abfs_cpk.db.t ORDER BY id",
            encryptionKey)
          assert(cometPlan.collect { case s: CometIcebergNativeScanExec => s }.isEmpty)
        } finally {
          spark.sql("DROP TABLE abfs_cpk.db.t")
        }
      }
    }
  }

  // Regression guard for both scheme gates: the native Iceberg storage factory has no arm for
  // `wasb` and admits `wasbs` for reads only, which `HadoopFileIO`, the FileIO here, does not
  // qualify for. The scan and the write must each be declined with a reason naming the scheme and
  // run in Spark, rather than be claimed and fail at execution with "Unsupported storage scheme".
  Seq("wasb" -> FakeWasbSchemeFileSystem.PREFIX, "wasbs" -> FakeWasbsSchemeFileSystem.PREFIX)
    .foreach { case (scheme, prefix) =>
      test(s"iceberg scan and write decline a $scheme table instead of failing at execution") {
        assume(icebergAvailable, "Iceberg not available in classpath")
        withTempIcebergDir { dir =>
          val catalog = s"${scheme}_catalog"
          val table = s"$catalog.db.${scheme}_table"
          val warehouse = s"$prefix${dir.getAbsolutePath}/warehouse"
          withSQLConf(
            s"spark.sql.catalog.$catalog" -> "org.apache.iceberg.spark.SparkCatalog",
            s"spark.sql.catalog.$catalog.type" -> "hadoop",
            s"spark.sql.catalog.$catalog.warehouse" -> warehouse,
            CometConf.COMET_ENABLED.key -> "true",
            CometConf.COMET_EXEC_ENABLED.key -> "true",
            CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true",
            CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> "true",
            CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> "true",
            // The VALUES source must be native, or the write is declined for its input before the
            // write serde (and its scheme gate) is ever consulted.
            CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true") {
            spark.sql(s"CREATE TABLE $table (id INT, name STRING) USING iceberg")
            try {
              val insertPlans = capturePlans(spark) {
                spark.sql(s"INSERT INTO $table VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Carol')")
              }
              assert(insertPlans.nonEmpty, "no INSERT plan was captured")
              val nativeWrites = insertPlans.flatMap(_.collectWithSubqueries {
                case w: CometIcebergWriteExec => w
              })
              assert(
                nativeWrites.isEmpty,
                s"the `$scheme://` write must fall back to Spark, but Comet claimed it:" +
                  s"\n${insertPlans.mkString("\n--\n")}")
              val writeReasons = insertPlans.flatMap(new ExtendedExplainInfo().getFallbackReasons)
              assert(
                writeReasons.exists(_.contains(s"unsupported storage scheme: $scheme")),
                s"the write must be declined for its scheme, got reasons: $writeReasons")

              val (_, cometPlan) =
                checkSparkAnswerAndFallbackReason(s"SELECT * FROM $table ORDER BY id", scheme)
              val nativeScans = cometPlan.collect { case s: CometIcebergNativeScanExec => s }
              assert(
                nativeScans.isEmpty,
                s"the `$scheme://` scan must fall back to Spark, but Comet claimed it:\n$cometPlan")
              // Nothing but the scheme may have caused the fallback: every reason names it,
              // except the one the operator above records about its now-Spark BatchScanExec child.
              val scanReasons = new ExtendedExplainInfo().getFallbackReasons(cometPlan)
              val unrelated = scanReasons.filterNot(_.contains(scheme))
              assert(
                unrelated.forall(_.contains("BatchScanExec")),
                s"fallback reasons other than the scheme were recorded: $unrelated")
            } finally {
              spark.sql(s"DROP TABLE $table")
            }
          }
        }
      }
    }

  test("native scan claims hdfs:// when libhdfs.schemes is unset (native-default lockstep)") {
    // Native `is_hdfs_scheme` treats `hdfs` as readable when `fs.comet.libhdfs.schemes` is unset,
    // so the JVM gate must agree and CLAIM `hdfs://`. Guards the `hdfs` default of
    // NativeConfig.resolveLibhdfsSchemes against the silent-fallback regression from #4525.
    val transformed = applyScanRule(writeParquet(FakeHdfsSchemeFileSystem.PREFIX))

    val cometScans = transformed.collect { case s: CometScanExec => s }
    val sparkScans = transformed.collect { case s: FileSourceScanExec => s }
    assert(
      cometScans.size == 1,
      "`hdfs://` is natively readable by default; Comet must claim the scan, " +
        s"but it fell back to Spark:\n$transformed")
    assert(sparkScans.isEmpty, s"expected no leftover Spark FileSourceScanExec:\n$transformed")
  }

  test("scheme gate claims a libhdfs scheme only when the session lists it") {
    val fakePath = writeParquet(FakeHDFSFileSystem.PREFIX)
    // The same files through the local filesystem.
    val localPath = s"file:${fakePath.stripPrefix(FakeHDFSFileSystem.PREFIX)}"
    val bareKey = CometConf.COMET_LIBHDFS_SCHEMES_KEY
    val unsupported = "Unsupported filesystem schemes: fake"
    def readerOnly(scheme: String): String =
      s"does not support filesystem scheme(s) $scheme listed in $bareKey only through reader " +
        "options"
    // (case, path, SQLConf, reader options, expected fallback reason or None when claimed).
    // newHadoopConf copies the bare key from SQLConf, and a runtime SET of the `spark.hadoop.`
    // key with its prefix, so native never routes `fake` through libhdfs for the latter. libhdfs
    // never sees reader options, so a scheme only they list is declined, even a local one.
    val cases = Seq(
      (
        "bare key in SQLConf",
        fakePath,
        Seq(bareKey -> "fake,hdfs"),
        Map.empty[String, String],
        None),
      ("reader option", fakePath, Nil, Map(bareKey -> "fake,hdfs"), Some(readerOnly("fake"))),
      (
        "runtime SET of the spark.hadoop. key",
        fakePath,
        Seq(CometConf.COMET_LIBHDFS_SCHEMES.key -> "fake,hdfs"),
        Map.empty[String, String],
        Some(unsupported)),
      (
        "reader option removes a session-listed scheme",
        fakePath,
        Seq(bareKey -> "fake,hdfs"),
        Map(bareKey -> "hdfs"),
        Some(unsupported)),
      (
        "reader-only natively readable scheme",
        localPath,
        Nil,
        Map(bareKey -> "file"),
        Some(readerOnly("file"))))
    // Every case runs, and the failure lists each one that broke.
    val errors = cases.flatMap { case (name, path, conf, readOptions, expectedReason) =>
      val transformed = applyScanRule(path, conf, readOptions)
      val claimed = transformed.collect { case s: CometScanExec => s }.nonEmpty
      lazy val reasons = new ExtendedExplainInfo().getFallbackReasons(transformed)
      expectedReason match {
        case None if !claimed => Some(s"$name: Comet must claim the scan:\n$transformed")
        case Some(_) if claimed => Some(s"$name: the scan must fall back:\n$transformed")
        case Some(reason) if !reasons.exists(_.contains(reason)) =>
          Some(s"$name: expected a reason containing '$reason', got reasons: $reasons")
        case _ => None
      }
    }
    assert(errors.isEmpty, errors.mkString("\n"))
  }

  /** Writes a 10-row Parquet table at `prefix` plus the suite's temp dir and returns its path. */
  private def writeParquet(prefix: String): String = {
    val path = s"$prefix${fakeRootDir.getAbsolutePath}/data"
    spark.range(0, 10).toDF("id").write.format("parquet").mode(SaveMode.Overwrite).save(path)
    path
  }

  /**
   * Plans a read of `path` with `readOptions` and Comet off, then applies `CometScanRule` to that
   * plan with the native scan enabled and `conf` set. Nothing is executed. (var capture:
   * withSQLConf returns Unit on 3.5.)
   */
  private def applyScanRule(
      path: String,
      conf: Seq[(String, String)] = Nil,
      readOptions: Map[String, String] = Map.empty): SparkPlan = {
    var sparkPlan: SparkPlan = null
    withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
      sparkPlan = spark.read.options(readOptions).parquet(path).queryExecution.executedPlan
    }
    var transformed: SparkPlan = null
    val scanConf = Seq(
      CometConf.COMET_ENABLED.key -> "true",
      CometConf.COMET_NATIVE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_ENABLED.key -> "true")
    withSQLConf(scanConf ++ conf: _*) {
      transformed = CometScanRule(spark).apply(stripAQEPlan(sparkPlan))
    }
    transformed
  }

  /** Applies CometScanRule to the Spark plan of `read` and returns the scans it claimed. */
  private def claimedScans(read: => org.apache.spark.sql.DataFrame): Seq[CometScanExec] = {
    var sparkPlan: SparkPlan = null
    withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
      sparkPlan = read.queryExecution.executedPlan
    }
    var claimed: Seq[CometScanExec] = Nil
    withSQLConf(
      CometConf.COMET_ENABLED.key -> "true",
      CometConf.COMET_NATIVE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_ENABLED.key -> "true") {
      claimed = CometScanRule(spark)
        .apply(stripAQEPlan(sparkPlan))
        .collect { case s: CometScanExec => s }
    }
    claimed
  }

  test("parquet gate: a scan over two object stores of different schemes is claimed") {
    // The native scan forwards the object store options of every scheme it reads.
    val localPath = s"file://${fakeRootDir.getAbsolutePath}/mixed-local"
    val hdfsPath = s"${FakeHdfsSchemeFileSystem.PREFIX}${fakeRootDir.getAbsolutePath}/mixed-hdfs"
    spark.range(0, 5).toDF("id").write.mode(SaveMode.Overwrite).parquet(localPath)
    spark.range(5, 10).toDF("id").write.mode(SaveMode.Overwrite).parquet(hdfsPath)

    assert(claimedScans(spark.read.parquet(localPath)).size == 1)
    assert(claimedScans(spark.read.parquet(hdfsPath)).size == 1)
    assert(
      claimedScans(spark.read.parquet(localPath, hdfsPath)).size == 1,
      "a scan over file:// and hdfs:// stores must be claimed")
  }

  test("multiStoreFallbackReason: a store read through an alias, and a bucketed scan") {
    def reason(
        bucketed: Boolean,
        locations: Seq[String],
        aliases: Set[String] = Set.empty,
        libhdfs: Set[String] = Set("hdfs")): Option[String] =
      CometScanUtils.multiStoreFallbackReason(
        "Native Parquet scan",
        locations.map(new URI(_)),
        aliases,
        libhdfs,
        bucketed)

    assert(reason(bucketed = true, Nil).isEmpty)
    // One store, however it is spelled, never falls back.
    assert(reason(bucketed = true, Seq("s3a://bucket-a/t/p=1", "s3://bucket-a/t/p=2")).isEmpty)
    assert(reason(bucketed = true, Seq("/tmp/t/p=1", "file:///tmp/t/p=2")).isEmpty)
    // Several stores: packed per store, unless the scan is bucketed.
    assert(reason(bucketed = false, Seq("s3a://bucket-a/t", "s3a://bucket-b/t")).isEmpty)
    assert(reason(bucketed = false, Seq("gs://bucket-a/t", "gs://bucket-b/t")).isEmpty)
    assert(reason(bucketed = false, Seq("hdfs://nn1/t", "hdfs://nn2/t")).isEmpty)
    val bucketedS3 = reason(bucketed = true, Seq("s3a://bucket-a/t/p=1", "s3a://bucket-b/t/p=2"))
    assert(
      bucketedS3.contains(
        "Native Parquet scan of a bucketed table reads paths in object stores s3://bucket-a, " +
          "s3://bucket-b, but reads each table bucket through one store"))
    val bucketedHdfs = reason(bucketed = true, Seq("hdfs://nn1/t/p=1", "hdfs://nn2/t/p=2"))
    assert(bucketedHdfs.exists(_.contains("hdfs://nn1 (libhdfs), hdfs://nn2 (libhdfs)")))
    // Stores of different schemes each get their own scheme's settings.
    assert(reason(bucketed = false, Seq("s3a://bucket-a/t", "gs://bucket-b/t")).isEmpty)
    assert(reason(bucketed = false, Seq("s3a://bucket-a/t", "hdfs://nn1/t")).isEmpty)
    assert(reason(bucketed = false, Seq("file:///tmp/t", "hdfs://nn1/t")).isEmpty)
    // s3 read through libhdfs and s3a read natively are two stores of one bucket.
    assert(
      reason(
        bucketed = false,
        Seq("s3://bucket-a/t", "s3a://bucket-a/u"),
        libhdfs = Set("s3")).isEmpty)
    // Alias paths in different buckets get each bucket's alias settings.
    val blob = Set("blob")
    assert(reason(bucketed = false, Seq("blob://bucket-a/t", "s3a://bucket-b/u"), blob).isEmpty)
    assert(reason(bucketed = false, Seq("blob://bucket-a/t", "blob://bucket-b/u"), blob).isEmpty)
    // A store read through an alias and another scheme would get the alias settings for both.
    def sharedStore(schemes: String): String =
      s"Native Parquet scan reads the object store s3://bucket-a through schemes $schemes, " +
        "but forwards one set of settings per store"
    assert(
      reason(bucketed = false, Seq("blob://bucket-a/t", "s3a://bucket-a/u"), blob)
        .contains(sharedStore("blob, s3a")))
    // Alias settings are scoped by bucket, so a port does not separate the stores.
    assert(
      reason(bucketed = false, Seq("blob://bucket-a:9000/t", "s3a://bucket-a/u"), blob)
        .contains(sharedStore("blob, s3a")))
    assert(
      reason(bucketed = false, Seq("s3a://bucket-a:9000/u", "blob://bucket-a/t"), blob)
        .contains(sharedStore("blob, s3a")))
    assert(
      reason(bucketed = false, Seq("blob://user@bucket-a/t", "s3a://bucket-a/u"), blob)
        .contains(sharedStore("blob, s3a")))
    assert(
      reason(bucketed = false, Seq("s3://bucket-a/t", "blob:///bucket-a/u"), blob)
        .contains(sharedStore("blob, s3")))
    assert(
      reason(
        bucketed = false,
        Seq("blob://bucket-a/t", "wasabi://bucket-a/u"),
        Set("blob", "wasabi")).contains(sharedStore("blob, wasabi")))
    assert(
      reason(bucketed = true, Seq("blob://bucket-a/t", "s3a://bucket-a/u"), blob)
        .contains(sharedStore("blob, s3a")))
    // An alias path with no bucket gets its alias settings as every bucket's settings.
    val noBucket =
      "Native Parquet scan reads an S3-compliant alias path with no bucket next to other S3 " +
        "paths, but would apply its alias settings to every bucket"
    assert(reason(bucketed = false, Seq("blob:///"), blob).isEmpty)
    assert(reason(bucketed = false, Seq("blob:///", "s3a://bucket-b/u"), blob).contains(noBucket))
    assert(
      reason(bucketed = false, Seq("blob:///", "blob://bucket-b/u"), blob).contains(noBucket))
    assert(reason(bucketed = false, Seq("blob:///", "gs://bucket-b/u"), blob).isEmpty)
    // Two aliases with no bucket share the bucketless store.
    assert(
      reason(bucketed = false, Seq("blob:///", "wasabi:///"), Set("blob", "wasabi")).contains(
        "Native Parquet scan reads the object store s3:// through schemes blob, wasabi, but " +
          "forwards one set of settings per store"))
    // s3 read through libhdfs ignores the alias settings of its bucket.
    assert(
      reason(
        bucketed = false,
        Seq("s3://bucket-a/t", "blob://bucket-a/u"),
        blob,
        libhdfs = Set("s3")).isEmpty)
    // A bucketed scan over stores of different schemes.
    assert(
      reason(bucketed = true, Seq("s3a://bucket-a/t", "gs://bucket-b/t")).contains(
        "Native Parquet scan of a bucketed table reads paths in object stores gs://bucket-b, " +
          "s3://bucket-a, but reads each table bucket through one store"))
  }

  test("packFilesPerStore: no partition mixes stores, and one store packs as Spark does") {
    val maxSplitBytes = 100L
    val random = new Random(6746)
    def file(store: String, name: String, length: Long): PartitionedFile =
      PartitionedFile(
        InternalRow.empty,
        SparkPath.fromUrlString(s"s3a://$store/t/$name.parquet"),
        0,
        length,
        Array.empty[String],
        0,
        length)
    def storeOf(file: PartitionedFile): String = file.pathUri.getAuthority
    def pack(files: Seq[PartitionedFile]): Seq[FilePartition] =
      FilePartition.getFilePartitions(spark, files, maxSplitBytes)
    def layout(partitions: Seq[FilePartition]): Seq[(Int, Seq[String])] =
      partitions.map(p => (p.index, p.files.map(_.filePath.toString).toSeq))

    // A small open cost lets several files share a partition.
    withSQLConf(SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "1") {
      var sparkMixedRounds = 0
      (1 to 200).foreach { round =>
        val numStores = 1 + random.nextInt(3)
        def randomFile(i: Int): PartitionedFile =
          file(s"bucket-${random.nextInt(numStores)}", s"f$i", 1L + random.nextInt(150))
        val files = (0 until random.nextInt(30)).map(randomFile).sortBy(-_.length)
        if (pack(files).exists(_.files.map(storeOf).distinct.length > 1)) {
          sparkMixedRounds += 1
        }
        val partitions = CometScanUtils.packFilesPerStore(files, storeOf)(pack)

        withClue(s"round $round, layout ${layout(partitions)}: ") {
          assert(partitions.map(_.index) == partitions.indices)
          assert(partitions.forall(_.files.map(storeOf).distinct.length == 1))
          assert(
            partitions.flatMap(_.files.map(_.filePath.toString)).sorted ==
              files.map(_.filePath.toString).sorted)
          if (files.map(storeOf).distinct.size <= 1) {
            assert(layout(partitions) == layout(pack(files)))
          }
          // Each store's files are packed as Spark packs them on their own.
          files.map(storeOf).distinct.foreach { store =>
            assert(layout(partitions.filter(p => storeOf(p.files.head) == store)).map(_._2) ==
              layout(pack(files.filter(f => storeOf(f) == store))).map(_._2))
          }
          // Stores come in the order the files first name them.
          assert(
            partitions.map(p => storeOf(p.files.head)).distinct == files.map(storeOf).distinct)

          // Splitting Spark's partitions keeps first-seen store order and file order.
          val sparkPartitions = pack(files)
          val split = CometScanUtils.splitPartitionsByStore(sparkPartitions, storeOf)
          val expectedSplit = sparkPartitions.flatMap { partition =>
            val inPartition = partition.files.toSeq
            inPartition.map(storeOf).distinct.map { store =>
              inPartition.filter(f => storeOf(f) == store).map(_.filePath.toString)
            }
          }
          assert(split.map(_.index) == split.indices)
          assert(split.map(_.files.map(_.filePath.toString).toSeq) == expectedSplit)
        }
      }
      assert(sparkMixedRounds > 0, "Spark's packing never mixed stores, so nothing was tested")
    }
  }

  test("packFilesPerStore and splitPartitionsByStore compare each file's store once") {
    // Comparing every file with every store is slow for a scan over many stores.
    val numFiles = 2000
    val numStores = 200
    val equalsCalls = new AtomicLong()
    val files = (0 until numFiles).map { i =>
      PartitionedFile(
        InternalRow.empty,
        SparkPath.fromUrlString(s"s3a://bucket-${i % numStores}/f$i.parquet"),
        0,
        1,
        Array.empty[String],
        0,
        1)
    }
    def storeOf(file: PartitionedFile): CountingKey =
      new CountingKey(file.pathUri.getAuthority.stripPrefix("bucket-").toInt, equalsCalls)
    val maxEqualsCalls = 8L * numFiles

    val packed = CometScanUtils.packFilesPerStore(files, storeOf) { files =>
      Seq(FilePartition(0, files.toArray))
    }
    assert(packed.size == numStores)
    assert(equalsCalls.get <= maxEqualsCalls, s"packing made ${equalsCalls.get} comparisons")

    equalsCalls.set(0)
    val split =
      CometScanUtils.splitPartitionsByStore(Seq(FilePartition(0, files.toArray)), storeOf)
    assert(split.size == numStores)
    assert(equalsCalls.get <= maxEqualsCalls, s"splitting made ${equalsCalls.get} comparisons")
  }

  test("libhdfs s3 and native s3a files of one bucket land in separate partitions") {
    def file(path: String): PartitionedFile =
      PartitionedFile(
        InternalRow.empty,
        SparkPath.fromUrlString(path),
        0,
        1,
        Array.empty[String],
        0,
        1)
    def storeOf(file: PartitionedFile): NativeConfig.ObjectStoreKey =
      NativeConfig.objectStoreKey(file.pathUri, Set.empty, Set("s3"))
    val files = Seq(file("s3://bucket/1.parquet"), file("s3a://bucket/2.parquet"))
    def paths(partitions: Seq[FilePartition]): Seq[Seq[String]] =
      partitions.map(_.files.map(_.filePath.toString).toSeq)

    withSQLConf(SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "1") {
      val packed = CometScanUtils.packFilesPerStore(files, storeOf) { files =>
        FilePartition.getFilePartitions(spark, files, 100L)
      }
      assert(paths(packed) == Seq(Seq("s3://bucket/1.parquet"), Seq("s3a://bucket/2.parquet")))
    }
    val split =
      CometScanUtils.splitPartitionsByStore(Seq(FilePartition(0, files.toArray)), storeOf)
    assert(paths(split) == Seq(Seq("s3://bucket/1.parquet"), Seq("s3a://bucket/2.parquet")))
  }

  test("splitPartitionsByStore: each partition is split per store, keeping file order") {
    // The partition value is the number in the file name.
    def file(path: String): PartitionedFile =
      PartitionedFile(
        InternalRow(path.split('/').last.takeWhile(_.isDigit).toInt),
        SparkPath.fromUrlString(path),
        0,
        1,
        Array.empty[String],
        0,
        1)
    def storeOf(file: PartitionedFile): String = file.pathUri.getAuthority
    def layout(partitions: Seq[FilePartition]): Seq[(Int, Seq[String])] =
      partitions.map(p => (p.index, p.files.map(_.filePath.toString).toSeq))

    val single = Seq(
      FilePartition(0, Array(file("s3a://a/1.csv"), file("s3a://a/2.csv"))),
      FilePartition(1, Array(file("s3a://b/3.csv"))))
    assert(CometScanUtils.splitPartitionsByStore(single, storeOf) == single)

    val mixed = Seq(
      FilePartition(
        0,
        Array(file("s3a://a/1.csv"), file("s3a://b/2.csv"), file("s3a://a/3.csv"))),
      FilePartition(1, Array(file("s3a://b/4.csv"))))
    val split = CometScanUtils.splitPartitionsByStore(mixed, storeOf)
    assert(
      layout(split) == Seq(
        0 -> Seq("s3a://a/1.csv", "s3a://a/3.csv"),
        1 -> Seq("s3a://b/2.csv"),
        2 -> Seq("s3a://b/4.csv")))
    assert(split.flatMap(_.files.map(_.partitionValues.getInt(0))) == Seq(1, 3, 2, 4))
  }

  // --- Iceberg scans over ABFS ---------------------------------------------------------------
  //
  // Planner-level: a real CometScanRule over a real Iceberg table whose data files are registered
  // in the manifests with the paths the test names. Planning reads manifests, never the data
  // files, so nothing is executed.

  /**
   * Plans `SELECT id` over an Iceberg table whose data files sit at `dataFiles`, applies
   * `CometScanRule` with native Iceberg scans enabled, and returns the scans the rule claimed
   * plus the fallback reasons it left on the ones it declined. `catalogProps` are set on the
   * catalog before its first use, so its FileIO is built with them. The warehouse, and so the
   * table metadata, sits under `metadataPrefix`; an empty prefix leaves it on the local
   * filesystem.
   */
  private def planIcebergScan(
      dataFiles: Seq[String],
      catalogProps: Seq[(String, String)] = Seq.empty,
      metadataPrefix: String,
      adlsFileIO: Boolean = false): (Seq[CometBatchScanExec], Set[String]) = {
    // A catalog of its own, so no test reads another's cached catalog or warehouse.
    val catalog = s"abfs_gate_${UUID.randomUUID().toString.take(8)}"
    var claimed = Seq.empty[CometBatchScanExec]
    var reasons = Set.empty[String]
    val catalogConfs = catalogProps.map { case (k, v) => s"spark.sql.catalog.$catalog.$k" -> v }
    withTempIcebergDir { dir =>
      val confs = Seq(
        s"spark.sql.catalog.$catalog" -> "org.apache.iceberg.spark.SparkCatalog",
        s"spark.sql.catalog.$catalog.type" -> "hadoop",
        s"spark.sql.catalog.$catalog.warehouse" ->
          s"$metadataPrefix${dir.getAbsolutePath}/warehouse") ++ catalogConfs
      withSQLConf(confs: _*) {
        spark.sql(s"CREATE TABLE $catalog.db.t (id INT) USING iceberg")
        val table = loadIcebergTable(spark, catalog, "db", "t").asInstanceOf[Table]
        val append = table.newAppend()
        dataFiles.foreach { path =>
          append.appendFile(
            DataFiles
              .builder(table.spec())
              .withPath(path)
              .withFormat(FileFormat.PARQUET)
              .withFileSizeInBytes(1024)
              .withRecordCount(1)
              .build())
        }
        append.commit()

        // The Spark plan first, with Comet off, then the rule alone: no execution.
        var sparkPlan: SparkPlan = null
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          sparkPlan = spark.sql(s"SELECT id FROM $catalog.db.t").queryExecution.executedPlan
        }
        if (adlsFileIO) useAdlsFileIO(sparkPlan)
        withSQLConf(
          CometConf.COMET_ENABLED.key -> "true",
          CometConf.COMET_EXEC_ENABLED.key -> "true",
          CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {
          val transformed = CometScanRule(spark).apply(stripAQEPlan(sparkPlan))
          claimed = transformed.collect { case s: CometBatchScanExec => s }
          reasons = transformed
            .collect { case s: BatchScanExec =>
              s.getTagValue(CometExplainInfo.FALLBACK_REASONS).getOrElse(Set.empty[String])
            }
            .flatten
            .toSet
        }
      }
    }
    (claimed, reasons)
  }

  /** Gives the Iceberg table each scan of `plan` reads an `ADLSFileIO`. */
  private def useAdlsFileIO(plan: SparkPlan): Unit = {
    val scans = plan.collect { case s: BatchScanExec => s.scan }
    assert(scans.nonEmpty, s"no Iceberg scan in:\n$plan")
    scans.foreach { scan =>
      val table = IcebergReflection.getTable(scan).get.asInstanceOf[HasTableOperations]
      val ops = table.operations()
      val field = classOf[HadoopTableOperations].getDeclaredField("fileIO")
      field.setAccessible(true)
      field.set(ops, adlsFileIOClass.getConstructor(classOf[FileIO]).newInstance(ops.io()))
      assert(table.asInstanceOf[Table].io().getClass.getSimpleName == "ADLSFileIO")
    }
  }

  /**
   * A FileIO class that carries iceberg-java's `ADLSFileIO` name, which is what the gates go by,
   * and reads through the FileIO it is built with. The real class cannot be loaded without the
   * Azure SDK, which is not on the test classpath.
   */
  private lazy val adlsFileIOClass: Class[_ <: FileIO] = {
    val source =
      """package org.apache.iceberg.azure.adlsv2;
        |import org.apache.iceberg.io.*;
        |public class ADLSFileIO implements FileIO {
        |  private final FileIO delegate;
        |  public ADLSFileIO(FileIO delegate) { this.delegate = delegate; }
        |  public InputFile newInputFile(String path) { return delegate.newInputFile(path); }
        |  public OutputFile newOutputFile(String path) { return delegate.newOutputFile(path); }
        |  public void deleteFile(String path) { delegate.deleteFile(path); }
        |  public java.util.Map<String, String> properties() {
        |    return java.util.Collections.singletonMap(
        |        "adls.sas-token.acct.blob.core.windows.net", "sig");
        |  }
        |}
        |""".stripMargin
    val dir = Files.createTempDirectory(fakeRootDir.toPath, "adls").toFile
    val file = new File(dir, "ADLSFileIO.java")
    FileUtils.writeStringToFile(file, source, StandardCharsets.UTF_8)
    val iceberg = new File(classOf[FileIO].getProtectionDomain.getCodeSource.getLocation.toURI)
    val args =
      Seq("-proc:none", "-cp", iceberg.getPath, "-d", dir.getPath, file.getPath)
    val exit = ToolProvider.getSystemJavaCompiler.run(null, null, null, args: _*)
    assert(exit == 0, "could not compile the ADLSFileIO stand-in")
    val name = "org.apache.iceberg.azure.adlsv2.ADLSFileIO"
    val bytes = FileUtils.readFileToByteArray(new File(dir, s"${name.replace('.', '/')}.class"))
    new DefiningClassLoader(classOf[FileIO].getClassLoader)
      .define(name, bytes)
      .asSubclass(classOf[FileIO])
  }

  private val abfsPrefix = "abfss://data@acct.dfs.core.windows.net"

  private def abfsReasonsMatching(reasons: Set[String], text: String): Boolean =
    reasons.exists(_.contains(text))

  test("iceberg abfss scan: one store per scan, abfs and abfss of a container are one store") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    val (_, multi) = planIcebergScan(
      Seq(s"$abfsPrefix/t/1.parquet", "abfss://other@acct.dfs.core.windows.net/t/2.parquet"),
      metadataPrefix = abfsPrefix)
    assert(
      abfsReasonsMatching(multi, "more than one ABFS container or account"),
      s"two containers must fall back: $multi")

    val (claimed, reasons) = planIcebergScan(
      Seq(s"$abfsPrefix/t/1.parquet", "abfss://data@ACCT.dfs.core.windows.net:443/t/2.parquet"),
      metadataPrefix = abfsPrefix)
    assert(
      claimed.nonEmpty,
      s"one container, whatever its case or default port, must be claimed: $reasons")
  }

  test("iceberg abfs scan: plain-HTTP abfs is read natively only without always.use.https") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    val files =
      Seq(s"$abfsPrefix/t/1.parquet", "abfs://data@acct.dfs.core.windows.net/t/2.parquet")
    val (claimed, reasons) = planIcebergScan(files, metadataPrefix = abfsPrefix)
    assert(
      claimed.isEmpty && abfsReasonsMatching(reasons, "use abfss://"),
      s"abfs:// over HTTPS in the JVM must fall back: $reasons")

    val (claimedHttp, httpReasons) = planIcebergScan(
      files,
      catalogProps = Seq("hadoop.fs.azure.always.use.https" -> "false"),
      metadataPrefix = abfsPrefix)
    assert(claimedHttp.nonEmpty, s"abfs:// over HTTP on both sides must be claimed: $httpReasons")
  }

  test("iceberg abfss scan: catalog hadoop.* credentials reach native, FileIO adls.* do not") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    val accountKey = "c2VjcmV0LWtleS0xMjM0NQ=="
    val (claimed, reasons) = planIcebergScan(
      Seq(s"$abfsPrefix/t/1.parquet"),
      catalogProps = Seq(
        "hadoop.fs.azure.account.key.acct.dfs.core.windows.net" -> accountKey,
        "adls.sas-token.acct.dfs.core.windows.net" -> "sv=1&sig=ignored"),
      metadataPrefix = abfsPrefix)
    assert(claimed.size == 1, s"the scan must be claimed: $reasons")
    val adls = claimed.head.nativeIcebergScanMetadata.get.catalogProperties.filter {
      case (k, _) => k.startsWith("adls.")
    }
    assert(adls == Map("adls.account-name" -> "acct", "adls.account-key" -> accountKey))
  }

  test("iceberg abfss scan: an empty scan is declined for an ABFS encryption key") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    val key = "fs.azure.encryption.encoded.client-provided-key"
    val (claimed, reasons) = planIcebergScan(
      Seq.empty,
      catalogProps = Seq(s"hadoop.$key" -> "c2VjcmV0"),
      metadataPrefix = abfsPrefix)
    assert(claimed.isEmpty && abfsReasonsMatching(reasons, key), s"got: $reasons")
  }

  test("iceberg abfss scan: a data file without a dfs host is declined") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    val (claimed, reasons) = planIcebergScan(
      Seq("abfss://data@acct.blob.core.windows.net/t/1.parquet"),
      metadataPrefix = abfsPrefix)
    assert(
      claimed.isEmpty && abfsReasonsMatching(reasons, "cannot open the ABFS location"),
      s"got: $reasons")
  }

  test("iceberg wasbs scan: a table read through HadoopFileIO is declined") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    val (claimed, reasons) = planIcebergScan(
      Seq("wasbs://data@acct.blob.core.windows.net/t/1.parquet"),
      metadataPrefix = abfsPrefix)
    assert(
      claimed.isEmpty && abfsReasonsMatching(reasons, "Hadoop's WASB driver"),
      s"got: $reasons")
  }

  test("iceberg wasbs scan: a table read through ADLSFileIO is claimed") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    val wasbsPrefix = FakeWasbsSchemeFileSystem.PREFIX
    val (claimed, reasons) = planIcebergScan(
      Seq(s"$wasbsPrefix/t/1.parquet", s"$wasbsPrefix/t/2.parquet"),
      metadataPrefix = wasbsPrefix,
      adlsFileIO = true)
    assert(claimed.nonEmpty, s"must be claimed: $reasons")

    val (claimedWasb, wasbReasons) = planIcebergScan(
      Seq("wasb://data@acct.blob.core.windows.net/t/1.parquet"),
      metadataPrefix = FakeWasbSchemeFileSystem.PREFIX,
      adlsFileIO = true)
    assert(
      claimedWasb.isEmpty && abfsReasonsMatching(wasbReasons, "scheme 'wasb'"),
      s"got: $wasbReasons")
  }

  test("iceberg scan mixing abfss and wasbs files of a container is declined") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    // With HadoopFileIO the two schemes authenticate differently, so a `wasbs` file must not
    // reach native on the credentials of the `abfss` ones.
    Seq(false, true).foreach { adlsFileIO =>
      val (claimed, reasons) = planIcebergScan(
        Seq(s"$abfsPrefix/t/1.parquet", s"${FakeWasbsSchemeFileSystem.PREFIX}/t/2.parquet"),
        metadataPrefix = abfsPrefix,
        adlsFileIO = adlsFileIO)
      assert(
        claimed.isEmpty &&
          abfsReasonsMatching(reasons, "more than one ABFS container or account"),
        s"ADLSFileIO $adlsFileIO, got: $reasons")
    }
  }

  test("iceberg abfss scan: ABFS mixed with another storage is declined") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    val mix = "mixes ABFS with other storage"
    val (claimedS3, s3Reasons) = planIcebergScan(
      Seq(s"$abfsPrefix/t/1.parquet", "s3a://bucket/t/2.parquet"),
      metadataPrefix = abfsPrefix)
    assert(claimedS3.isEmpty && abfsReasonsMatching(s3Reasons, mix), s"got: $s3Reasons")

    val (claimedLocal, localReasons) =
      planIcebergScan(Seq(s"$abfsPrefix/t/1.parquet"), metadataPrefix = "")
    assert(claimedLocal.isEmpty && abfsReasonsMatching(localReasons, mix), s"got: $localReasons")

    val (claimedOnAbfs, onAbfsReasons) =
      planIcebergScan(Seq("s3a://bucket/t/1.parquet"), metadataPrefix = abfsPrefix)
    assert(
      claimedOnAbfs.isEmpty && abfsReasonsMatching(onAbfsReasons, mix),
      s"got: $onAbfsReasons")
  }

}

/**
 * Defines a class from its bytes even when `parent` has one of the same name, as the Iceberg
 * runtime jar does for `ADLSFileIO`: `loadClass` would ask the parent first and return that one.
 */
private class DefiningClassLoader(parent: ClassLoader) extends ClassLoader(parent) {
  def define(name: String, bytes: Array[Byte]): Class[_] =
    defineClass(name, bytes, 0, bytes.length)
}

/** A store key that counts the calls to its `equals`. */
private class CountingKey(val id: Int, equalsCalls: AtomicLong) {
  override def hashCode(): Int = id

  override def equals(other: Any): Boolean = {
    equalsCalls.incrementAndGet()
    other match {
      case key: CountingKey => key.id == id
      case _ => false
    }
  }
}
