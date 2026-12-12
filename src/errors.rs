// Gatey's error messages, in one place so the handlers and the resource docs use the same text.
// Like OBP-API's errors, each starts with a code (GATEY-NNNNN) that callers and agents can match on.

// The request had no OBP access token
pub const NO_TOKEN: &str = "GATEY-10001: No OBP access token. Send the header Authorization: Bearer <your OBP access token>.";
// OBP-API did not accept the token
pub const TOKEN_REJECTED: &str = "GATEY-10002: OBP-API did not accept this access token. Check that it is current and was issued for an OBP Consumer.";
// OBP-API could not be reached, so Gatey cannot decide anything
pub const OBP_API_UNAVAILABLE: &str = "GATEY-10003: Gatey could not reach OBP-API to check who is calling. Try again later.";
// The bank id in the path is not one OBP could have
pub const INVALID_BANK_ID: &str = "GATEY-10004: Invalid bank id. A bank id has only letters, digits, dots, hyphens and underscores.";
// OBP-API has no bank with this id
pub const BANK_NOT_FOUND: &str = "GATEY-10005: Bank not found. OBP-API has no bank with this id.";
// The caller may not use Gatey here
pub const CANNOT_USE_GATEY: &str = "GATEY-10006: You may not use Gatey here. You need the Role CanUseGatey at this bank, or at SYS for requests that name no bank. A Role held at SYS does not cover a bank.";
// A limit is reached
pub const LIMIT_REACHED: &str = "GATEY-10007: A Gatey limit is reached. Wait until the period named here is over, or ask the operator to change the limit.";
// No models are set up in this Gatey
pub const MODELS_NOT_SET_UP: &str = "GATEY-10008: This Gatey has no model provider set up. The operator must set GATEY_ANTHROPIC_API_KEY.";
// A cost limit applies, and Gatey does not count cost yet
pub const COST_NOT_COUNTED: &str = "GATEY-10009: A cost limit applies to this request, and Gatey does not count cost yet. The request is refused so the limit is not exceeded. Ask the operator to use a token limit.";
// Redis could not be reached
pub const COUNTERS_UNAVAILABLE: &str = "GATEY-10010: Gatey could not reach its counters, so it cannot check your limits. Try again later.";
// The request body is not a Messages request Gatey can read
pub const INVALID_REQUEST_BODY: &str = "GATEY-10011: Invalid request body. Send a JSON Messages request with a model, as for Anthropic's Messages API.";
// The model provider could not be reached
pub const MODELS_UNAVAILABLE: &str = "GATEY-10012: Gatey could not reach the model provider. Try again later.";
