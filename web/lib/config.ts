/**
 * Public dashboard configuration.
 * Never hardcodes secret keys or live AWS credentials.
 */

function formatAccountId(raw: string): string {
  const digits = raw.replace(/\D/g, "");
  if (digits.length === 12) {
    return `${digits.slice(0, 4)}-${digits.slice(4, 8)}-${digits.slice(8)}`;
  }
  return raw.trim() || "IAM Role / STS";
}

const rawAccount =
  process.env.NEXT_PUBLIC_AWS_ACCOUNT_ID ||
  process.env.AWS_ACCOUNT_ID ||
  "";

export const APP_CONFIG = {
  awsAccountId: formatAccountId(rawAccount),
  awsRegion: process.env.NEXT_PUBLIC_AWS_REGION || "us-east-1",
  apiBaseUrl: (process.env.NEXT_PUBLIC_API_BASE_URL || "").replace(/\/+$/, ""),
  bedrockModelLabel:
    process.env.NEXT_PUBLIC_BEDROCK_MODEL_LABEL || "Amazon Bedrock · Claude Sonnet 4.6",
  modeLabel: "StrandsOps 2.0",
  modeHint: "Live AWS read-only telemetry + interactive browser simulation",
} as const;
