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
import org.apache.hadoop.security.alias.CredentialProviderFactory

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

  private val CredentialProviderPath = "hadoop.security.credential.provider.path"

  private val AlwaysUseHttps = "fs.azure.always.use.https"

  private lazy val coreDefaults: Configuration = {
    val conf = new Configuration(false)
    conf.addResource("core-default.xml")
    conf
  }

  /**
   * The schemes of the locations handled here. `wasbs` counts: iceberg-java's `ADLSFileIO` and
   * iceberg-rust both open it, and catalogs vend its SAS token under its
   * `<account>.blob.<suffix>` host. iceberg-rust reads it through the account's `dfs` endpoint.
   * `wasb` does not: iceberg-rust reaches it over plain HTTP, and `ADLSFileIO` over HTTPS.
   */
  def isAbfsScheme(scheme: String): Boolean =
    scheme == "abfs" || scheme == "abfss" || scheme == WasbsScheme

  private val WasbsScheme = "wasbs"

  /** True for a `wasbs` location, which only an `ADLSFileIO` table may read natively. */
  def isWasbsLocation(location: String): Boolean = location.startsWith(s"$WasbsScheme:")

  /** True when `location`'s scheme, read up to the first `:` as native does, is ABFS. */
  def isAbfsLocation(location: String): Boolean = {
    val colon = location.indexOf(':')
    colon > 0 && isAbfsScheme(location.substring(0, colon))
  }

  /**
   * The container and account host of an ABFS location, as iceberg-rust's Azure storage reads
   * them. `store` names what one set of credentials opens, whatever the scheme or default port;
   * `uri` is the authority alone, for resolving those credentials.
   */
  final case class AbfsAuthority(scheme: String, container: String, host: String) {
    def store: String = s"$container@$host".toLowerCase(Locale.ROOT)
    def uri: Either[String, URI] =
      try Right(new URI(s"$scheme://$container@$host/"))
      catch {
        case _: java.net.URISyntaxException =>
          Left(s"Comet cannot parse the ABFS authority $scheme://$container@$host")
      }
  }

  /**
   * The container and host of `location`, or why iceberg-rust cannot open it: its Azure storage
   * takes the container from the user info, requires a `<account>.dfs.<endpoint suffix>` host
   * (`<account>.blob.<endpoint suffix>` for `wasbs`), and connects to the scheme's default port
   * whatever the location names. String-based, like the native parser, because an Iceberg
   * location may carry characters `java.net.URI` rejects.
   */
  def abfsAuthority(location: String): Either[String, AbfsAuthority] = {
    val colon = location.indexOf(':')
    val scheme = location.take(colon.max(0))
    val rest = location.substring(colon + 1)
    if (!rest.startsWith("//")) {
      Left("it has no authority")
    } else {
      val authority = rest.drop(2).takeWhile(c => c != '/' && c != '?' && c != '#')
      val at = authority.lastIndexOf('@')
      val container = if (at < 0) "" else authority.take(at).takeWhile(_ != ':')
      val hostAndPort = authority.drop(at + 1)
      val host = hostAndPort.takeWhile(_ != ':')
      val labels = host.split("\\.", -1).toSeq
      val port = hostAndPort.dropWhile(_ != ':').drop(1)
      val defaultPort = if (scheme == "abfs") "80" else "443"
      val service = if (scheme == WasbsScheme) "blob" else "dfs"
      if (container.isEmpty) {
        Left("it names no container (`<container>@<account>...`)")
      } else if (labels.length < 3 || labels.exists(_.isEmpty) ||
        !labels(1).equalsIgnoreCase(service)) {
        Left(s"its host is not `<account>.$service.<endpoint suffix>`")
      } else if (port.nonEmpty && port != defaultPort) {
        Left(s"it names port $port, and the native storage connects to $defaultPort")
      } else {
        Right(AbfsAuthority(scheme, container, host))
      }
    }
  }

  def abfsLocationProblem(location: String): Option[String] = abfsAuthority(
    location).swap.toOption

  /** `location`'s scheme and authority without a password, for messages. */
  def displayAbfsAuthority(location: String): String = {
    val colon = location.indexOf(':')
    val authority = location
      .substring(colon + 1)
      .stripPrefix("//")
      .takeWhile(c => c != '/' && c != '?' && c != '#')
    val at = authority.lastIndexOf('@')
    val container = if (at < 0) "" else authority.take(at).takeWhile(_ != ':') + "@"
    s"${location.take(colon.max(0))}://$container${authority.drop(at + 1)}"
  }

  /**
   * Why native cannot reach an `abfs://` location over the transport the JVM uses, or None.
   * iceberg-rust reaches `abfs://` over plain HTTP. hadoop-azure uses HTTPS unless
   * `fs.azure.always.use.https` is false, and `ADLSFileIO` always does: sending the request in
   * plain text would fail on an account that requires secure transfer, the default, and expose
   * its credentials on one that does not. `abfss://` is HTTPS on both sides.
   */
  def abfsTransportProblem(location: String, hadoopConf: Option[Configuration]): Option[String] =
    if (!location.startsWith("abfs:")) {
      None
    } else if (hadoopConf.exists(!_.getBoolean(AlwaysUseHttps, true))) {
      None
    } else {
      val jvm = if (hadoopConf.isDefined) s"hadoop-azure ($AlwaysUseHttps)" else "ADLSFileIO"
      Some(
        s"$jvm reaches abfs:// locations over HTTPS, and Comet's native Iceberg storage over " +
          "plain HTTP; use abfss://")
    }

  /**
   * The `adls.*` properties for `uri` from the Hadoop configuration, or why the native Iceberg
   * reader or writer cannot use the authentication hadoop-azure resolves for it. A configuration
   * that names no ABFS authentication yields no properties without loading hadoop-azure, so a
   * table read through `ADLSFileIO` does not need it on the classpath.
   */
  def fromHadoop(hadoopConf: Configuration, uri: URI): Either[String, Map[String, String]] =
    credentialProviderAliases(hadoopConf).flatMap { aliases =>
      val encryption =
        (explicitKeys(hadoopConf, _.startsWith(EncryptionKeyPrefix)) ++
          aliases.filter(_.startsWith(EncryptionKeyPrefix))).distinct.sorted
      resolveUnlessEncrypted(hadoopConf, uri, encryption)
    }

  private def resolveUnlessEncrypted(
      hadoopConf: Configuration,
      uri: URI,
      encryption: Seq[String]): Either[String, Map[String, String]] = {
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
  private[comet] def translate(
      uri: URI,
      outcome: Outcome): Either[String, Map[String, String]] = {
    val location = NativeConfig.displayAuthority(uri)
    def unsupported(what: String): Left[String, Nothing] =
      Left(s"Comet's native Iceberg storage does not support $what for $location")
    // A blank value would leave the native storage to fall through to a managed identity.
    def required(key: String, normalize: String => String = _.trim): Either[String, String] =
      outcome match {
        case Resolved(_, _, values) =>
          values
            .get(key)
            .map(normalize)
            .filter(_.nonEmpty)
            .toRight(s"$key is empty for $location")
        case _ => Left(s"$key is not resolved for $location")
      }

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
          case _ if account.isEmpty =>
            unsupported("a location without a storage account")
          case ("SharedKey", _) =>
            required(Keys.ACCOUNT_KEY).map(key => Map(AccountName -> account, AccountKey -> key))
          case ("SAS", None) =>
            required(Keys.SAS_FIXED_TOKEN, _.trim.stripPrefix("?").trim).map(token =>
              Map(AccountName -> account, SasToken -> token))
          case ("SAS", Some(provider)) =>
            unsupported(s"ABFS SAS token provider $provider")
          case ("OAuth", Some(Providers.CLIENT_CREDS)) =>
            clientCredentials(values.getOrElse(Keys.CLIENT_ENDPOINT, "")) match {
              case Some((authorityHost, tenant)) =>
                for {
                  clientId <- required(Keys.CLIENT_ID)
                  clientSecret <- required(Keys.CLIENT_SECRET)
                } yield Map(
                  AccountName -> account,
                  ClientId -> clientId,
                  ClientSecret -> clientSecret,
                  TenantId -> tenant,
                  AuthorityHost -> authorityHost)
              case None =>
                unsupported(
                  s"the OAuth client credentials endpoint in ${Keys.CLIENT_ENDPOINT} " +
                    "(it must be an https URL whose path names the tenant)")
            }
          // OpenDAL's azdls before 0.60 hands `adls.client-id` to its IMDS provider, as
          // AZURE_CLIENT_ID in an environment built from the config alone. From 0.60 it reads the
          // process environment and passes the client id to the client-secret provider only, so
          // bumping OpenDAL in iceberg-rust changes which identity this resolves to.
          case ("OAuth", Some(Providers.MSI)) =>
            val endpoint = values.getOrElse(Keys.MSI_ENDPOINT, DefaultImdsEndpoint)
            if (endpoint.stripSuffix("/") != DefaultImdsEndpoint) {
              unsupported(s"a managed identity endpoint other than $DefaultImdsEndpoint")
            } else if (values.get(Keys.MSI_TENANT).exists(_.trim.nonEmpty)) {
              // Hadoop adds the tenant's authority to the IMDS request; OpenDAL cannot.
              unsupported(s"a managed identity tenant (${Keys.MSI_TENANT})")
            } else {
              Right(
                Map(AccountName -> account) ++
                  values.get(Keys.CLIENT_ID).map(_.trim).filter(_.nonEmpty).map(ClientId -> _))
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
   * The keys of `fileIOProperties` that `ADLSFileIO` would honour and iceberg-rust would not, and
   * the credential keys whose value is blank, sorted. Names only: the values can be credentials.
   */
  def unsupportedFileIOProperties(fileIOProperties: Map[String, String]): Seq[String] =
    fileIOProperties
      .filter { case (key, value) =>
        UnsupportedFileIOKeyPrefixes.exists(p => key == p || key.startsWith(p + ".")) ||
        (isCredentialKey(key) && value.trim.stripPrefix("?").trim.isEmpty)
      }
      .keys
      .toSeq
      .sorted

  // A blank credential would leave the native storage to fall through to a managed identity.
  private def isCredentialKey(key: String): Boolean =
    Seq(AccountKey, JavaSharedKeyAccountKey, SasToken, ClientSecret).contains(key) ||
      key.startsWith(SasToken + ".")

  /**
   * The FileIO properties native receives for an ABFS table, which authenticates as its FileIO
   * does for the data location. A FileIO with a Hadoop configuration (`HadoopFileIO`) reads no
   * `adls.*` property, so they are dropped and the Hadoop-derived ones apply alone. Any other
   * (`ADLSFileIO`) authenticates from these alone: iceberg-java's shared-key names are added
   * under iceberg-rust's, which win when both are set, and the account name is lowercased to
   * match the host iceberg-rust compares it with.
   */
  def fileIOPropertiesFor(
      fileIOProperties: Map[String, String],
      usesHadoopConf: Boolean): Map[String, String] =
    if (usesHadoopConf) {
      fileIOProperties.filter { case (key, _) => !key.startsWith("adls.") }
    } else {
      val translated =
        Seq(
          JavaSharedKeyAccountName -> AccountName,
          JavaSharedKeyAccountKey -> AccountKey).flatMap { case (javaKey, rustKey) =>
          fileIOProperties.get(javaKey).map(rustKey -> _)
        }.toMap
      val merged = translated ++ fileIOProperties
      merged ++ merged.get(AccountName).map(AccountName -> _.toLowerCase(Locale.ROOT))
    }

  /**
   * The authority host and tenant for a client credentials endpoint such as
   * `https://login.microsoftonline.com/<tenant>/oauth2/token`, by the rule the native Parquet
   * scan applies to the same key (`oauth_endpoint_parts` in
   * `native/core/src/parquet/objectstore/azure.rs`): the tenant is the segment before the last
   * `oauth2`, or the first segment when there is none, and the authority host is the origin plus
   * every segment before the tenant. A path that starts with `oauth2` names no tenant.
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
    segments.lift(tenantAt).filter(t => t.nonEmpty && oauth2 != 0).map { tenant =>
      val port = if (uri.getPort == -1 || uri.getPort == 443) "" else s":${uri.getPort}"
      val origin = s"https://${uri.getHost.toLowerCase(Locale.ROOT)}$port"
      ((origin +: segments.take(tenantAt)).mkString("/"), tenant)
    }
  }

  /** The storage account: the first label of the URI host. */
  private[comet] def accountName(uri: URI): String =
    Option(uri.getHost).getOrElse("").takeWhile(_ != '.').toLowerCase(Locale.ROOT)

  /**
   * The aliases (names, never values) the Hadoop credential providers hold, which
   * `Configuration.iterator` does not list. A provider that cannot be listed is a reason to fall
   * back: it could hold an encryption key.
   */
  private def credentialProviderAliases(hadoopConf: Configuration): Either[String, Seq[String]] =
    if (!Option(hadoopConf.getTrimmed(CredentialProviderPath)).exists(_.nonEmpty)) {
      Right(Nil)
    } else {
      try {
        Right(CredentialProviderFactory.getProviders(hadoopConf).asScala.toSeq.flatMap { p =>
          p.getAliases.asScala.toSeq
        })
      } catch {
        case e: Exception =>
          Left(
            "Comet's native Iceberg storage could not list the Hadoop credential providers in " +
              s"$CredentialProviderPath (${e.getClass.getName})")
      }
    }

  // A credential provider (a JCEKS keystore, for example) can hold any auth key, and
  // `Configuration.iterator` does not list what it holds, so it hands the decision to Hadoop.
  private def namesAbfsAuthentication(hadoopConf: Configuration): Boolean = {
    val authKeys = AbfsAuthResolver.plainAuthKeys ++ AbfsAuthResolver.passwordAuthKeys
    Option(hadoopConf.getTrimmed(CredentialProviderPath)).exists(_.nonEmpty) ||
    explicitKeys(
      hadoopConf,
      key => authKeys.exists(auth => key == auth || key.startsWith(auth + "."))).nonEmpty
  }

  // Keys set other than by Hadoop's own `*-default.xml`, sorted. A value equal to the
  // core-default.xml one counts as unset: a FileIO's Configuration is rebuilt entry by entry, so
  // its defaults lose their source.
  private def explicitKeys(hadoopConf: Configuration, matches: String => Boolean): Seq[String] =
    hadoopConf
      .iterator()
      .asScala
      .map(_.getKey)
      .filter(matches)
      .filter { key =>
        val fromDefaults = Option(hadoopConf.getPropertySources(key)) match {
          case Some(sources) if sources.nonEmpty => sources.forall(_.endsWith("-default.xml"))
          case _ => false
        }
        !fromDefaults && hadoopConf.getRaw(key) != coreDefaults.getRaw(key)
      }
      .toSeq
      .sorted
}
