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
import java.nio.file.Files

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import org.apache.commons.io.FileUtils
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.security.alias.CredentialProviderFactory

import org.apache.comet.objectstore.AbfsAuthResolver._
import org.apache.comet.objectstore.IcebergAdlsProperties._

class IcebergAdlsPropertiesSuite extends AnyFunSuite with Matchers {

  private val uri = new URI("abfss://data@MyAcct.dfs.core.windows.net/db/t/data/f.parquet")

  test("translate - shared key and fixed SAS token carry the account name") {
    translate(uri, Resolved("SharedKey", None, Map(Keys.ACCOUNT_KEY -> "k3y"))) shouldBe
      Right(Map(AccountName -> "myacct", AccountKey -> "k3y"))
    translate(uri, Resolved("SAS", None, Map(Keys.SAS_FIXED_TOKEN -> "?sv=1&sig=x"))) shouldBe
      Right(Map(AccountName -> "myacct", SasToken -> "sv=1&sig=x"))
  }

  test("translate - client credentials split the endpoint into authority host and tenant") {
    val values = Map(
      Keys.CLIENT_ID -> "id",
      Keys.CLIENT_SECRET -> "secret",
      Keys.CLIENT_ENDPOINT -> "https://login.microsoftonline.com/tenant-1/oauth2/token")
    translate(uri, Resolved("OAuth", Some(Providers.CLIENT_CREDS), values)) shouldBe Right(
      Map(
        AccountName -> "myacct",
        ClientId -> "id",
        ClientSecret -> "secret",
        TenantId -> "tenant-1",
        AuthorityHost -> "https://login.microsoftonline.com"))
  }

  test("translate - managed identity only at the default IMDS endpoint") {
    val imds = "http://169.254.169.254/metadata/identity/oauth2/token"
    translate(
      uri,
      Resolved(
        "OAuth",
        Some(Providers.MSI),
        Map(Keys.MSI_ENDPOINT -> imds, Keys.CLIENT_ID -> "uami"))) shouldBe
      Right(Map(AccountName -> "myacct", ClientId -> "uami"))
    translate(
      uri,
      Resolved("OAuth", Some(Providers.MSI), Map(Keys.MSI_ENDPOINT -> imds))) shouldBe
      Right(Map(AccountName -> "myacct"))
    translate(
      uri,
      Resolved(
        "OAuth",
        Some(Providers.MSI),
        Map(Keys.MSI_ENDPOINT -> imds, Keys.CLIENT_ID -> " "))) shouldBe Right(
      Map(AccountName -> "myacct"))
    translate(
      uri,
      Resolved(
        "OAuth",
        Some(Providers.MSI),
        Map(Keys.MSI_ENDPOINT -> imds, Keys.MSI_TENANT -> "t"))).swap
      .getOrElse(fail("tenant admitted")) should include(Keys.MSI_TENANT)

    val custom = translate(
      uri,
      Resolved(
        "OAuth",
        Some(Providers.MSI),
        Map(Keys.MSI_ENDPOINT -> "http://localhost:50342/x")))
    custom.swap.toOption.get should include("managed identity endpoint")
  }

  test("translate - mechanisms the native storage cannot run fall back without values") {
    val secret = "s3cr3t-value"
    val cases = Seq(
      Resolved("OAuth", Some(Providers.WORKLOAD_IDENTITY), Map(Keys.CLIENT_ID -> secret)) ->
        "Workload Identity",
      Resolved("OAuth", Some(Providers.REFRESH_TOKEN), Map(Keys.REFRESH_TOKEN -> secret)) ->
        Providers.REFRESH_TOKEN,
      Resolved(
        "OAuth",
        Some(Providers.CLIENT_CREDS),
        Map(
          Keys.CLIENT_ENDPOINT -> "http://login/t/oauth2/token",
          Keys.CLIENT_SECRET -> secret)) ->
        Keys.CLIENT_ENDPOINT,
      Declined("SAS", Some("com.example.SasProvider")) -> "com.example.SasProvider",
      Failed("java.lang.IllegalArgumentException", "Invalid account key.") ->
        "Invalid account key.")
    cases.foreach { case (outcome, expected) =>
      val reason = translate(uri, outcome).swap.toOption.getOrElse(fail(s"$outcome translated"))
      reason should include(expected)
      reason should not include secret
    }
  }

  test("translate - blank resolved values fall back instead of reaching a managed identity") {
    val endpoint = Keys.CLIENT_ENDPOINT -> "https://login.microsoftonline.com/t/oauth2/token"
    Seq(
      Resolved("SharedKey", None, Map(Keys.ACCOUNT_KEY -> " ")) -> Keys.ACCOUNT_KEY,
      Resolved("SharedKey", None, Map.empty) -> Keys.ACCOUNT_KEY,
      Resolved("SAS", None, Map(Keys.SAS_FIXED_TOKEN -> "?")) -> Keys.SAS_FIXED_TOKEN,
      Resolved("SAS", None, Map(Keys.SAS_FIXED_TOKEN -> " ? ")) -> Keys.SAS_FIXED_TOKEN,
      Resolved(
        "OAuth",
        Some(Providers.CLIENT_CREDS),
        Map(endpoint, Keys.CLIENT_ID -> "id", Keys.CLIENT_SECRET -> "")) -> Keys.CLIENT_SECRET,
      Resolved("OAuth", Some(Providers.CLIENT_CREDS), Map(endpoint, Keys.CLIENT_SECRET -> "s")) ->
        Keys.CLIENT_ID).foreach { case (outcome, key) =>
      translate(uri, outcome).swap.toOption.getOrElse(fail(s"$outcome translated")) should
        include(key)
    }
    translate(
      new URI("abfss://data@.dfs.core.windows.net/f"),
      Resolved("SharedKey", None, Map(Keys.ACCOUNT_KEY -> "k"))).isLeft shouldBe true
  }

  test("translate - no Hadoop authentication yields no properties") {
    translate(uri, Unconfigured) shouldBe Right(Map.empty)
  }

  test("clientCredentials - tenant before the last oauth2, path prefix kept, http rejected") {
    clientCredentials("https://login.microsoftonline.com/t1/oauth2/v2.0/token") shouldBe
      Some(("https://login.microsoftonline.com", "t1"))
    clientCredentials("https://proxy.example.com:8443/aad/t2/oauth2/token") shouldBe
      Some(("https://proxy.example.com:8443/aad", "t2"))
    clientCredentials("https://login.microsoftonline.com:443/t3") shouldBe
      Some(("https://login.microsoftonline.com", "t3"))
    clientCredentials("http://login.microsoftonline.com/t1/oauth2/token") shouldBe None
    clientCredentials("https://login.microsoftonline.com/oauth2/token") shouldBe None
    clientCredentials("https://login.microsoftonline.com/") shouldBe None
    clientCredentials("not a url") shouldBe None
  }

  test("fromHadoop - no ABFS authentication keys skips hadoop-azure and yields nothing") {
    val conf = new Configuration(false)
    conf.set("fs.azure.read.request.size", "4194304")
    fromHadoop(conf, uri) shouldBe Right(Map.empty)
  }

  test("fromHadoop - an account key held only in a credential provider is resolved") {
    val dir = Files.createTempDirectory("iceberg-adls")
    try {
      val conf = new Configuration(false)
      conf.set(
        CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH,
        s"jceks://file${dir.resolve("creds.jceks").toUri.getRawPath}")
      val provider = CredentialProviderFactory.getProviders(conf).get(0)
      val accountKey = "c2VjcmV0LWtleS0xMjM0NQ=="
      provider.createCredentialEntry(
        s"${Keys.ACCOUNT_KEY}.myacct.dfs.core.windows.net",
        accountKey.toCharArray)
      provider.flush()

      fromHadoop(conf, new URI("abfss://data@myacct.dfs.core.windows.net/t/f.parquet")) shouldBe
        Right(Map(AccountName -> "myacct", AccountKey -> accountKey))
    } finally {
      FileUtils.deleteDirectory(dir.toFile)
    }
  }

  test("fromHadoop - an encryption key held only in a credential provider falls back") {
    val dir = Files.createTempDirectory("iceberg-adls")
    try {
      val conf = new Configuration(false)
      conf.set(
        CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH,
        s"jceks://file${dir.resolve("creds.jceks").toUri.getRawPath}")
      val provider = CredentialProviderFactory.getProviders(conf).get(0)
      val alias = "fs.azure.encryption.encoded.client-provided-key.myacct.dfs.core.windows.net"
      provider.createCredentialEntry(alias, "c2VjcmV0LWtleQ==".toCharArray)
      provider.flush()

      val reason = fromHadoop(conf, new URI("abfss://data@myacct.dfs.core.windows.net/f")).swap
        .getOrElse(fail("an encryption key in a keystore was admitted"))
      reason should include(alias)
      reason should not include "c2VjcmV0LWtleQ=="
    } finally {
      FileUtils.deleteDirectory(dir.toFile)
    }
  }

  test("fromHadoop - a credential provider that cannot be listed falls back") {
    val conf = new Configuration(false)
    conf.set(CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH, "unknownscheme://nowhere/x")
    fromHadoop(conf, uri).swap.getOrElse(fail("admitted")) should include(
      CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH)
  }

  test("fromHadoop - encryption settings fall back and name only the keys") {
    val conf = new Configuration(false)
    val key = "fs.azure.encryption.encoded.client-provided-key.myacct.dfs.core.windows.net"
    conf.set(key, "c2VjcmV0LWtleQ==")
    val reason = fromHadoop(conf, uri).swap.toOption.getOrElse(fail("encryption admitted"))
    reason should include(key)
    reason should not include "c2VjcmV0LWtleQ=="
  }

  test("ADLS FileIO properties - one credential source, shared key translated") {
    val fileIO = Map(
      "adls.shared-key.account.name" -> "MyAcct",
      "adls.shared-key.account.key" -> "k",
      "adls.sas-token.acct.dfs.core.windows.net" -> "sas",
      "client.region" -> "r")
    fileIOPropertiesFor(fileIO, usesHadoopConf = false) shouldBe fileIO ++ Map(
      AccountName -> "myacct",
      AccountKey -> "k")
    fileIOPropertiesFor(fileIO, usesHadoopConf = true) shouldBe Map("client.region" -> "r")
    fileIOPropertiesFor(
      Map("adls.shared-key.account.name" -> "java", AccountName -> "rust"),
      usesHadoopConf = false)(AccountName) shouldBe "rust"

    unsupportedFileIOProperties(
      Map(
        "adls.account-key" -> " ",
        "adls.shared-key.account.key" -> "k",
        "adls.sas-token.blank.dfs.core.windows.net" -> "?",
        "adls.token" -> "t",
        "adls.connection-string.acct.dfs.core.windows.net" -> "https://acct.example",
        "adls.sas-token.acct.dfs.core.windows.net" -> "sas",
        "adls.tokens" -> "unrelated")) shouldBe
      Seq(
        "adls.account-key",
        "adls.connection-string.acct.dfs.core.windows.net",
        "adls.sas-token.blank.dfs.core.windows.net",
        "adls.token")
  }

  test("abfsTransportProblem - abfs only where the JVM uses plain HTTP too") {
    val abfs = "abfs://data@acct.dfs.core.windows.net/f"
    val httpsDefault = new Configuration(false)
    val http = new Configuration(false)
    http.set("fs.azure.always.use.https", "false")

    abfsTransportProblem(abfs, Some(httpsDefault)).getOrElse(fail("admitted")) should include(
      "fs.azure.always.use.https")
    abfsTransportProblem(abfs, None).getOrElse(fail("admitted")) should include("ADLSFileIO")
    abfsTransportProblem(abfs, Some(http)) shouldBe None
    abfsTransportProblem("abfss://data@acct.dfs.core.windows.net/f", None) shouldBe None
    abfsTransportProblem("wasbs://data@acct.blob.core.windows.net/f", None) shouldBe None
  }

  test("abfsLocationProblem - container and <account>.dfs.<suffix> host required") {
    Seq(
      "abfss://data@acct.dfs.core.windows.net/t/f.parquet",
      "abfs://data@ACCT.DFS.core.chinacloudapi.cn/f",
      "abfss://data:pw@acct.dfs.core.windows.net:443/f",
      "abfs://data@acct.dfs.core.windows.net:80/f",
      "wasbs://data@acct.blob.core.windows.net/t/f.parquet",
      "wasbs://data@acct.blob.core.windows.net:443/f").foreach { location =>
      abfsLocationProblem(location) shouldBe None
    }
    Seq(
      "abfss://acct.dfs.core.windows.net/f" -> "container",
      "abfss://@acct.dfs.core.windows.net/f" -> "container",
      "abfss://data@/f" -> "host",
      "abfss://data@acct/f" -> "host",
      "abfss://data@acct.blob.core.windows.net/f" -> "host",
      "abfss://data@.dfs.core.windows.net/f" -> "host",
      "abfss://data@acct.dfs./f" -> "host",
      "abfss://data@acct.dfs.core.windows.net:8443/f" -> "port 8443",
      "abfs://data@acct.dfs.core.windows.net:443/f" -> "port 443",
      "wasbs://data@acct.dfs.core.windows.net/f" -> "<account>.blob.",
      "wasbs://data@acct.blob.core.windows.net:80/f" -> "port 80",
      "abfss:/data/f" -> "authority").foreach { case (location, problem) =>
      abfsLocationProblem(location).getOrElse(fail(s"$location admitted")) should include(problem)
    }
    abfsAuthority("abfss://data:pw@MyAcct.dfs.core.windows.net:443/p/c=United States/f") match {
      case Right(authority) =>
        authority.store shouldBe "data@myacct.dfs.core.windows.net"
        authority.uri shouldBe Right(new URI("abfss://data@MyAcct.dfs.core.windows.net/"))
      case Left(problem) => fail(problem)
    }
    displayAbfsAuthority("abfss://data:pw@acct.dfs.core.windows.net/f") shouldBe
      "abfss://data@acct.dfs.core.windows.net"
    isAbfsLocation("abfss://data@acct.dfs.core.windows.net/f") shouldBe true
    isAbfsLocation("ABFSS://data@acct.dfs.core.windows.net/f") shouldBe false
    isAbfsLocation("wasbs://data@acct.blob.core.windows.net/f") shouldBe true
    isAbfsLocation("wasb://data@acct.blob.core.windows.net/f") shouldBe false
    isAbfsLocation("s3://bucket/f") shouldBe false
  }
}
