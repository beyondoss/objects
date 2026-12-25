/** Ephemeral CA, server and client certificates for the TLS tests. */
// @peculiar/x509 depends on tsyringe which requires Reflect metadata.
import "reflect-metadata";

import {
  BasicConstraintsExtension,
  ExtendedKeyUsageExtension,
  SubjectAlternativeNameExtension,
  X509CertificateGenerator,
} from "@peculiar/x509";

// ── Certificate generation ───────────────────────────────────────────────────

export interface CertBundle {
  caPem: string;
  serverCertPem: string;
  serverKeyPem: string;
  clientCertPem: string;
  clientKeyPem: string;
}

function toPem(label: string, der: ArrayBuffer): string {
  const b64 = Buffer.from(der).toString("base64");
  return `-----BEGIN ${label}-----\n${
    b64.match(/.{1,64}/g)!.join("\n")
  }\n-----END ${label}-----\n`;
}

export async function generateTestCerts(): Promise<CertBundle> {
  const alg = { name: "ECDSA", namedCurve: "P-256" };
  const signingAlgorithm = { name: "ECDSA", hash: "SHA-256" } as EcdsaParams;
  const notBefore = new Date("2020-01-01");
  const notAfter = new Date("2099-12-31");

  // CA
  const caKeys = await crypto.subtle.generateKey(alg, true, ["sign", "verify"]);
  const caCert = await X509CertificateGenerator.createSelfSigned({
    keys: caKeys,
    name: "CN=Test CA",
    notBefore,
    notAfter,
    signingAlgorithm,
    extensions: [new BasicConstraintsExtension(true, undefined, true)],
  });

  // Server cert — localhost DNS + 127.0.0.1 IP SAN, serverAuth + clientAuth EKU
  const serverKeys = await crypto.subtle.generateKey(alg, true, [
    "sign",
    "verify",
  ]);
  const serverCert = await X509CertificateGenerator.create({
    subject: "CN=localhost",
    issuer: caCert.subject,
    publicKey: serverKeys.publicKey,
    signingKey: caKeys.privateKey,
    notBefore,
    notAfter,
    signingAlgorithm,
    extensions: [
      new SubjectAlternativeNameExtension([
        { type: "dns", value: "localhost" },
        { type: "ip", value: "127.0.0.1" },
      ]),
      new ExtendedKeyUsageExtension([
        "1.3.6.1.5.5.7.3.1", // serverAuth
        "1.3.6.1.5.5.7.3.2", // clientAuth
      ]),
    ],
  });

  // Client cert — clientAuth EKU only
  const clientKeys = await crypto.subtle.generateKey(alg, true, [
    "sign",
    "verify",
  ]);
  const clientCert = await X509CertificateGenerator.create({
    subject: "CN=client",
    issuer: caCert.subject,
    publicKey: clientKeys.publicKey,
    signingKey: caKeys.privateKey,
    notBefore,
    notAfter,
    signingAlgorithm,
    extensions: [
      new ExtendedKeyUsageExtension([
        "1.3.6.1.5.5.7.3.2", // clientAuth
      ]),
    ],
  });

  return {
    caPem: caCert.toString("pem"),
    serverCertPem: serverCert.toString("pem"),
    serverKeyPem: toPem(
      "PRIVATE KEY",
      await crypto.subtle.exportKey("pkcs8", serverKeys.privateKey),
    ),
    clientCertPem: clientCert.toString("pem"),
    clientKeyPem: toPem(
      "PRIVATE KEY",
      await crypto.subtle.exportKey("pkcs8", clientKeys.privateKey),
    ),
  };
}
