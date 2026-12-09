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

package org.apache.comet.objectstore

import java.net.URI
import java.util.Locale

import scala.jdk.CollectionConverters._

import org.apache.hadoop.conf.Configuration

import org.apache.comet.objectstore.AbfsAuthResolver.{Declined, Failed, Keys, Outcome, Providers, Resolved, Unconfigured}

/**
 * The `adls.*` properties iceberg-rust's Azure storage (OpenDAL `azdls`) reads for an
 * `abfs[s]://<container>@<account>.dfs.<suffix>/...` location, derived from the authentication
 * hadoop-azure resolves for it ([[AbfsAuthResolver]]) and from the Iceberg `ADLSFileIO`
 * properties a catalog hands over.
 *
 * The storage authenticates with a shared key, a SAS token, a service principal's client secret,
 * or a managed identity at the default IMDS endpoint. Every other mechanism is a reason to fall
 * back, so the native reader and writer never run with credentials other than the ones the JVM
 * would use.
 */
private[comet] object IcebergAdlsProperties {

  val AccountName = "adls.account-name"
  val AccountKey = "adls.account-key"
  val SasToken = "adls.sas-token"
  val ClientId = "adls.client-id"
  val ClientSecret = "adls.client-secret"
  val TenantId = "adls.tenant-id"
  val AuthorityHost = "adls.authority-host"

  /** iceberg-java `ADLSFileIO` keys for a shared key (`AzureProperties`). */
  private val JavaSharedKeyAccountName = "adls.shared-key.account.name"
  private val JavaSharedKeyAccountKey = "adls.shared-key.account.key"

  /**
   * `ADLSFileIO` keys that change how the JVM reaches or authenticates to storage and that
   * iceberg-rust does not read: `adls.connection-string.<account>` is the endpoint iceberg-java
   * uses for the account, `adls.token` a bearer token, and a custom token credential provider
   * runs Java code per request.
   */
  private val UnsupportedFileIOKeyPrefixes =
    Seq("adls.connection-string", "adls.token", "adls.token-credential-provider")

  /** The managed identity endpoint Hadoop and OpenDAL both default to. */
  private val DefaultImdsEndpoint = "http://169.254.169.254/metadata/identity/oauth2/token"

  /** The Hadoop ABFS key prefix for customer-provided keys and encryption context providers. */
  private val EncryptionKeyPrefix = "fs.azure.encryption."

  def isAbfsScheme(scheme: String): Boolean = scheme == "abfs" || scheme == "abfss"

  /**
   * The `adls.*` properties for `uri` from the Hadoop configuration, or why the native Iceberg
   * reader or writer cannot use the authentication hadoop-azure resolves for it. A configuration
   * that names no ABFS authentication yields no properties without loading hadoop-azure, so a
   * table read through `ADLSFileIO` does not need it on the classpath.
   */
  def fromHadoop(hadoopConf: Configuration, uri: URI): Either[String, Map[String, String]] = {
    val encryption = explicitKeys(hadoopConf, key => key.startsWith(EncryptionKeyPrefix))
    if (encryption.nonEmpty) {
      Left(
        "Comet's native Iceberg storage cannot apply ABFS encryption settings " +
          s"(${encryption.mkString(", ")}) for ${NativeConfig.displayAuthority(uri)}")
    } else if (!namesAbfsAuthentication(hadoopConf)) {
      Right(Map.empty)
    } else {
      translate(uri, AbfsAuthResolver.resolve(hadoopConf, uri))
    }
  }

  /** The `adls.*` properties for `uri` under `outcome`, or why native cannot use it. */
  private[comet] def translate(uri: URI, outcome: Outcome): Either[String, Map[String, String]] = {
    val location = NativeConfig.displayAuthority(uri)
    def unsupported(what: String): Left[String, Nothing] =
      Left(s"Comet's native Iceberg storage does not support $what for $location")

    outcome match {
      case Unconfigured => Right(Map.empty)
      case declinedOrFailed @ (_: Declined | _: Failed) =>
        Left(
          AbfsAuthResolver
            .nativeFallbackReason(uri, declinedOrFailed)
            .getOrElse(s"Native scan cannot use the ABFS authentication for $location"))
      case Resolved(authType, providerClass, values) =>
        val account = accountName(uri)
        (authType, providerClass) match {
          case ("SharedKey", _) =>
            Right(Map(AccountName -> account, AccountKey -> values(Keys.ACCOUNT_KEY)))
          case ("SAS", None) =>
            val token = values(Keys.SAS_FIXED_TOKEN).stripPrefix("?")
            Right(Map(AccountName -> account, SasToken -> token))
          case ("SAS", Some(provider)) =>
            unsupported(s"ABFS SAS token provider $provider")
          case ("OAuth", Some(Providers.CLIENT_CREDS)) =>
            clientCredentials(values.getOrElse(Keys.CLIENT_ENDPOINT, "")) match {
              case Some((authorityHost, tenant)) =>
                Right(
                  Map(
                    AccountName -> account,
                    ClientId -> values.getOrElse(Keys.CLIENT_ID, ""),
                    ClientSecret -> values.getOrElse(Keys.CLIENT_SECRET, ""),
                    TenantId -> tenant,
                    AuthorityHost -> authorityHost))
              case None =>
                unsupported(
                  s"the OAuth client credentials endpoint in ${Keys.CLIENT_ENDPOINT} " +
                    "(it must be an https URL whose path names the tenant)")
            }
          case ("OAuth", Some(Providers.MSI)) =>
            val endpoint = values.getOrElse(Keys.MSI_ENDPOINT, DefaultImdsEndpoint)
            if (endpoint.stripSuffix("/") != DefaultImdsEndpoint) {
              unsupported(s"a managed identity endpoint other than $DefaultImdsEndpoint")
            } else {
              Right(
                Map(AccountName -> account) ++
                  values.get(Keys.CLIENT_ID).filter(_.nonEmpty).map(ClientId -> _))
            }
          case ("OAuth", Some(Providers.WORKLOAD_IDENTITY)) =>
            unsupported(
              "ABFS Workload Identity: iceberg-rust's Azure storage (OpenDAL azdls before " +
                "0.60) does not read the federated token file")
          case (_, provider) =>
            val withProvider = provider.map(" with " + _).getOrElse("")
            unsupported(s"ABFS auth type $authType$withProvider")
        }
    }
  }

  /**
   * The keys of `fileIOProperties` that `ADLSFileIO` would honour and iceberg-rust would not,
   * sorted. Names only: the values can be credentials.
   */
  def unsupportedFileIOProperties(fileIOProperties: Map[String, String]): Seq[String] =
    fileIOProperties.keys.filter { key =>
      UnsupportedFileIOKeyPrefixes.exists(p => key == p || key.startsWith(p + "."))
    }.toSeq.sorted

  /**
   * `fileIOProperties` with iceberg-java's shared-key names added under iceberg-rust's. A key
   * iceberg-rust already reads wins over its iceberg-java spelling.
   */
  def translateFileIOProperties(fileIOProperties: Map[String, String]): Map[String, String] = {
    val translated =
      Seq(JavaSharedKeyAccountName -> AccountName, JavaSharedKeyAccountKey -> AccountKey)
        .flatMap { case (javaKey, rustKey) => fileIOProperties.get(javaKey).map(rustKey -> _) }
        .toMap
    translated ++ fileIOProperties
  }

  /**
   * The authority host and tenant for a client credentials endpoint such as
   * `https://login.microsoftonline.com/<tenant>/oauth2/token`, by the rule the native Parquet
   * scan applies to the same key (`oauth_endpoint_parts` in
   * `native/core/src/parquet/objectstore/azure.rs`): the tenant is the segment before the last
   * `oauth2`, or the first segment when there is none, and the authority host is the origin plus
   * every segment before the tenant.
   */
  private[comet] def clientCredentials(endpoint: String): Option[(String, String)] = {
    val uri =
      try new URI(endpoint.trim)
      catch { case _: java.net.URISyntaxException => return None }
    if (!Option(uri.getScheme).exists(_.equalsIgnoreCase("https")) || uri.getHost == null) {
      return None
    }
    val segments = Option(uri.getRawPath).getOrElse("").split('/').drop(1).toSeq
    val oauth2 = segments.lastIndexOf("oauth2")
    val tenantAt = if (oauth2 > 0) oauth2 - 1 else 0
    segments.lift(tenantAt).filter(_.nonEmpty).map { tenant =>
      val port = if (uri.getPort == -1 || uri.getPort == 443) "" else s":${uri.getPort}"
      val origin = s"https://${uri.getHost.toLowerCase(Locale.ROOT)}$port"
      ((origin +: segments.take(tenantAt)).mkString("/"), tenant)
    }
  }

  /** The storage account: the first label of the URI host. */
  private[comet] def accountName(uri: URI): String =
    Option(uri.getHost).getOrElse("").takeWhile(_ != '.').toLowerCase(Locale.ROOT)

  private def namesAbfsAuthentication(hadoopConf: Configuration): Boolean = {
    val authKeys = AbfsAuthResolver.plainAuthKeys ++ AbfsAuthResolver.passwordAuthKeys
    explicitKeys(
      hadoopConf,
      key => authKeys.exists(auth => key == auth || key.startsWith(auth + "."))).nonEmpty
  }

  // Keys a source other than Hadoop's own `*-default.xml` set, sorted.
  private def explicitKeys(hadoopConf: Configuration, matches: String => Boolean): Seq[String] =
    hadoopConf.iterator().asScala
      .map(_.getKey)
      .filter(matches)
      .filter { key =>
        Option(hadoopConf.getPropertySources(key)) match {
          case Some(sources) if sources.nonEmpty => !sources.forall(_.endsWith("-default.xml"))
          case _ => true
        }
      }
      .toSeq
      .sorted
}
