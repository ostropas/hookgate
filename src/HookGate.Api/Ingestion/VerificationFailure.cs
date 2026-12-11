namespace HookGate.Api.Ingestion;

internal enum VerificationFailure
{
    MalformedTenant,
    MalformedSignature,
    StaleTimestamp,
    NoActiveSecret,
    SignatureMismatch,
}
