use std::fmt;

use serde::{Deserialize, Serialize};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Error {
    Conflict,
    AccessDenied,
    InvalidSignatureException,
    SignatureDoesNotMatch,
    InvalidClientTokenId,
    MissingAuthenticationToken,
    RequestExpired,
    InvalidParameterValue,
    MissingParameter,
    InvalidAction,
    UnsupportedOperation,
    InternalFailure,
    ServiceUnavailable,
    RequestThrottled,
    InvalidAddress,
    SerializationException,
    InvalidSecurity,
    QueueDoesNotExist,
    QueueNameExists,
    QueueDeletedRecently,
    PurgeQueueInProgress,
    InvalidAttributeName,
    InvalidAttributeValue,
    ReceiptHandleIsInvalid,
    MessageNotInflight,
    OverLimit,
    InvalidMessageContents,
    EmptyBatchRequest,
    TooManyEntriesInBatchRequest,
    BatchEntryIdsNotDistinct,
    InvalidBatchEntryId,
    BatchRequestTooLong,
    InvalidNextToken,
    ExpiredToken,
    InvalidToken,
    IncompleteSignature,
    InvalidBatchEntryIdException,
}

impl Error {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::Conflict => "ServiceUnavailable",
            Self::AccessDenied => "AccessDenied",
            Self::InvalidSignatureException => "InvalidSignatureException",
            Self::SignatureDoesNotMatch => "SignatureDoesNotMatch",
            Self::InvalidClientTokenId => "InvalidClientTokenId",
            Self::MissingAuthenticationToken => "MissingAuthenticationToken",
            Self::RequestExpired => "RequestExpired",
            Self::InvalidParameterValue => "InvalidParameterValue",
            Self::MissingParameter => "MissingParameter",
            Self::InvalidAction => "InvalidAction",
            Self::UnsupportedOperation => "UnsupportedOperation",
            Self::InternalFailure => "InternalFailure",
            Self::ServiceUnavailable => "ServiceUnavailable",
            Self::RequestThrottled => "RequestThrottled",
            Self::InvalidAddress => "InvalidAddress",
            Self::SerializationException => "SerializationException",
            Self::InvalidSecurity => "InvalidSecurity",
            Self::QueueDoesNotExist => "QueueDoesNotExist",
            Self::QueueNameExists => "QueueNameExists",
            Self::QueueDeletedRecently => "QueueDeletedRecently",
            Self::PurgeQueueInProgress => "PurgeQueueInProgress",
            Self::InvalidAttributeName => "InvalidAttributeName",
            Self::InvalidAttributeValue => "InvalidAttributeValue",
            Self::ReceiptHandleIsInvalid => "ReceiptHandleIsInvalid",
            Self::MessageNotInflight => "MessageNotInflight",
            Self::OverLimit => "OverLimit",
            Self::InvalidMessageContents => "InvalidMessageContents",
            Self::EmptyBatchRequest => "EmptyBatchRequest",
            Self::TooManyEntriesInBatchRequest => "TooManyEntriesInBatchRequest",
            Self::BatchEntryIdsNotDistinct => "BatchEntryIdsNotDistinct",
            Self::InvalidBatchEntryId => "InvalidBatchEntryId",
            Self::BatchRequestTooLong => "BatchRequestTooLong",
            Self::InvalidNextToken => "InvalidNextToken",
            Self::ExpiredToken => "ExpiredToken",
            Self::InvalidToken => "InvalidToken",
            Self::IncompleteSignature => "IncompleteSignature",
            Self::InvalidBatchEntryIdException => "InvalidBatchEntryIdException",
        }
    }
    pub(crate) fn message(self) -> &'static str {
        match self {
            Self::QueueDoesNotExist => "The specified queue does not exist.",
            Self::QueueNameExists => "A queue already exists with different attributes.",
            Self::QueueDeletedRecently => {
                "Wait at least 60 seconds after deleting a queue before creating it again."
            }
            Self::ReceiptHandleIsInvalid => "The receipt handle is invalid.",
            Self::MessageNotInflight => "The message is not in flight.",
            Self::AccessDenied => "Access denied.",
            Self::ServiceUnavailable | Self::Conflict => "Service unavailable. Please retry.",
            Self::InvalidParameterValue => "Invalid parameter value.",
            _ => self.code(),
        }
    }
    pub(crate) fn legacy(self) -> &'static str {
        match self {
            Self::QueueDoesNotExist => "AWS.SimpleQueueService.NonExistentQueue",
            Self::QueueNameExists => "QueueAlreadyExists",
            Self::BatchEntryIdsNotDistinct => "AWS.SimpleQueueService.BatchEntryIdsNotDistinct",
            Self::BatchRequestTooLong => "AWS.SimpleQueueService.BatchRequestTooLong",
            Self::EmptyBatchRequest => "AWS.SimpleQueueService.EmptyBatchRequest",
            Self::InvalidBatchEntryId => "AWS.SimpleQueueService.InvalidBatchEntryId",
            Self::PurgeQueueInProgress => "AWS.SimpleQueueService.PurgeQueueInProgress",
            Self::QueueDeletedRecently => "AWS.SimpleQueueService.QueueDeletedRecently",
            Self::TooManyEntriesInBatchRequest => {
                "AWS.SimpleQueueService.TooManyEntriesInBatchRequest"
            }
            Self::UnsupportedOperation => "AWS.SimpleQueueService.UnsupportedOperation",
            Self::MessageNotInflight => "AWS.SimpleQueueService.MessageNotInflight",
            _ => self.code(),
        }
    }
    pub(crate) fn status(self, xml: bool) -> u16 {
        match self {
            Self::Conflict | Self::ServiceUnavailable => 503,
            Self::InternalFailure => 500,
            Self::AccessDenied
            | Self::InvalidSignatureException
            | Self::SignatureDoesNotMatch
            | Self::InvalidClientTokenId
            | Self::MissingAuthenticationToken
            | Self::ExpiredToken
            | Self::RequestExpired => 403,
            Self::InvalidAddress | Self::ReceiptHandleIsInvalid if xml => 404,
            Self::RequestThrottled
            | Self::OverLimit
            | Self::InvalidSecurity
            | Self::PurgeQueueInProgress
                if xml =>
            {
                403
            }
            _ => 400,
        }
    }
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}
impl std::error::Error for Error {}
