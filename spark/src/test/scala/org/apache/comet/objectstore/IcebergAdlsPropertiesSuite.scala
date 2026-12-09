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

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import org.apache.hadoop.conf.Configuration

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
    translate(uri, Resolved("OAuth", Some(Providers.MSI), Map(Keys.MSI_ENDPOINT -> imds))) shouldBe
      Right(Map(AccountName -> "myacct"))

    val custom = translate(
      uri,
      Resolved("OAuth", Some(Providers.MSI), Map(Keys.MSI_ENDPOINT -> "http://localhost:50342/x")))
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
        Map(Keys.CLIENT_ENDPOINT -> "http://login/t/oauth2/token", Keys.CLIENT_SECRET -> secret)) ->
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
    clientCredentials("https://login.microsoftonline.com/") shouldBe None
    clientCredentials("not a url") shouldBe None
  }

  test("fromHadoop - no ABFS authentication keys skips hadoop-azure and yields nothing") {
    val conf = new Configuration(false)
    conf.set("fs.azure.read.request.size", "4194304")
    fromHadoop(conf, uri) shouldBe Right(Map.empty)
  }

  test("fromHadoop - encryption settings fall back and name only the keys") {
    val conf = new Configuration(false)
    val key = "fs.azure.encryption.encoded.client-provided-key.myacct.dfs.core.windows.net"
    conf.set(key, "c2VjcmV0LWtleQ==")
    val reason = fromHadoop(conf, uri).swap.toOption.getOrElse(fail("encryption admitted"))
    reason should include(key)
    reason should not include "c2VjcmV0LWtleQ=="
  }

  test("ADLS FileIO properties - shared key translated, unsupported keys named") {
    translateFileIOProperties(
      Map(
        "adls.shared-key.account.name" -> "acct",
        "adls.shared-key.account.key" -> "k",
        "adls.sas-token.acct.dfs.core.windows.net" -> "sas")) shouldBe Map(
      AccountName -> "acct",
      AccountKey -> "k",
      "adls.shared-key.account.name" -> "acct",
      "adls.shared-key.account.key" -> "k",
      "adls.sas-token.acct.dfs.core.windows.net" -> "sas")
    translateFileIOProperties(
      Map("adls.shared-key.account.name" -> "java", AccountName -> "rust"))(AccountName) shouldBe
      "rust"

    unsupportedFileIOProperties(
      Map(
        "adls.token" -> "t",
        "adls.connection-string.acct.dfs.core.windows.net" -> "https://acct.example",
        "adls.sas-token.acct.dfs.core.windows.net" -> "sas",
        "adls.tokens" -> "unrelated")) shouldBe
      Seq("adls.connection-string.acct.dfs.core.windows.net", "adls.token")
  }
}
