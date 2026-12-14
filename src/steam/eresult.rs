//! Steam `EResult` codes. The name table is generated from SteamKit2's SteamLanguage.cs.

use std::fmt;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct EResult(pub i32);

impl EResult {
    pub const INVALID: EResult = EResult(0);
    pub const OK: EResult = EResult(1);
    pub const FAIL: EResult = EResult(2);
    pub const NO_CONNECTION: EResult = EResult(3);
    pub const INVALID_PASSWORD: EResult = EResult(5);
    pub const FILE_NOT_FOUND: EResult = EResult(9);
    pub const BUSY: EResult = EResult(10);
    pub const ACCESS_DENIED: EResult = EResult(15);
    pub const TIMEOUT: EResult = EResult(16);
    pub const SERVICE_UNAVAILABLE: EResult = EResult(20);
    pub const PENDING: EResult = EResult(22);
    pub const REVOKED: EResult = EResult(26);
    pub const EXPIRED: EResult = EResult(27);
    pub const TRY_ANOTHER_CM: EResult = EResult(48);
    pub const REMOTE_CALL_FAILED: EResult = EResult(55);
    pub const INVALID_SIGNATURE: EResult = EResult(121);
    pub const ACCOUNT_LOGON_DENIED: EResult = EResult(63);
    pub const INVALID_LOGIN_AUTH_CODE: EResult = EResult(65);
    pub const ACCOUNT_LOGIN_DENIED_NEED_TWO_FACTOR: EResult = EResult(85);
    pub const TWO_FACTOR_CODE_MISMATCH: EResult = EResult(88);
    pub const RATE_LIMIT_EXCEEDED: EResult = EResult(84);
    pub const TRY_LATER: EResult = EResult(131);

    pub fn is_ok(self) -> bool {
        self == Self::OK
    }

    /// Whether `self` represents a temporary Steam failure worth retrying after backoff.
    pub fn is_transient(self) -> bool {
        matches!(
            self,
            Self::NO_CONNECTION
                | Self::BUSY
                | Self::TIMEOUT
                | Self::SERVICE_UNAVAILABLE
                | Self::PENDING
                | Self::TRY_ANOTHER_CM
                | Self::REMOTE_CALL_FAILED
                | Self::RATE_LIMIT_EXCEEDED
                | Self::TRY_LATER
        )
    }

    pub fn name(self) -> Option<&'static str> {
        Some(match self.0 {
            0 => "Invalid",
            1 => "OK",
            2 => "Fail",
            3 => "NoConnection",
            5 => "InvalidPassword",
            6 => "LoggedInElsewhere",
            7 => "InvalidProtocolVer",
            8 => "InvalidParam",
            9 => "FileNotFound",
            10 => "Busy",
            11 => "InvalidState",
            12 => "InvalidName",
            13 => "InvalidEmail",
            14 => "DuplicateName",
            15 => "AccessDenied",
            16 => "Timeout",
            17 => "Banned",
            18 => "AccountNotFound",
            19 => "InvalidSteamID",
            20 => "ServiceUnavailable",
            21 => "NotLoggedOn",
            22 => "Pending",
            23 => "EncryptionFailure",
            24 => "InsufficientPrivilege",
            25 => "LimitExceeded",
            26 => "Revoked",
            27 => "Expired",
            28 => "AlreadyRedeemed",
            29 => "DuplicateRequest",
            30 => "AlreadyOwned",
            31 => "IPNotFound",
            32 => "PersistFailed",
            33 => "LockingFailed",
            34 => "LogonSessionReplaced",
            35 => "ConnectFailed",
            36 => "HandshakeFailed",
            37 => "IOFailure",
            38 => "RemoteDisconnect",
            39 => "ShoppingCartNotFound",
            40 => "Blocked",
            41 => "Ignored",
            42 => "NoMatch",
            43 => "AccountDisabled",
            44 => "ServiceReadOnly",
            45 => "AccountNotFeatured",
            46 => "AdministratorOK",
            47 => "ContentVersion",
            48 => "TryAnotherCM",
            49 => "PasswordRequiredToKickSession",
            50 => "AlreadyLoggedInElsewhere",
            51 => "Suspended",
            52 => "Cancelled",
            53 => "DataCorruption",
            54 => "DiskFull",
            55 => "RemoteCallFailed",
            56 => "PasswordUnset",
            57 => "ExternalAccountUnlinked",
            58 => "PSNTicketInvalid",
            59 => "ExternalAccountAlreadyLinked",
            60 => "RemoteFileConflict",
            61 => "IllegalPassword",
            62 => "SameAsPreviousValue",
            63 => "AccountLogonDenied",
            64 => "CannotUseOldPassword",
            65 => "InvalidLoginAuthCode",
            66 => "AccountLogonDeniedNoMail",
            67 => "HardwareNotCapableOfIPT",
            68 => "IPTInitError",
            69 => "ParentalControlRestricted",
            70 => "FacebookQueryError",
            71 => "ExpiredLoginAuthCode",
            72 => "IPLoginRestrictionFailed",
            73 => "AccountLockedDown",
            74 => "AccountLogonDeniedVerifiedEmailRequired",
            75 => "NoMatchingURL",
            76 => "BadResponse",
            77 => "RequirePasswordReEntry",
            78 => "ValueOutOfRange",
            79 => "UnexpectedError",
            80 => "Disabled",
            81 => "InvalidCEGSubmission",
            82 => "RestrictedDevice",
            83 => "RegionLocked",
            84 => "RateLimitExceeded",
            85 => "AccountLoginDeniedNeedTwoFactor",
            86 => "ItemDeleted",
            87 => "AccountLoginDeniedThrottle",
            88 => "TwoFactorCodeMismatch",
            89 => "TwoFactorActivationCodeMismatch",
            90 => "AccountAssociatedToMultiplePartners",
            91 => "NotModified",
            92 => "NoMobileDevice",
            93 => "TimeNotSynced",
            94 => "SmsCodeFailed",
            95 => "AccountLimitExceeded",
            96 => "AccountActivityLimitExceeded",
            97 => "PhoneActivityLimitExceeded",
            98 => "RefundToWallet",
            99 => "EmailSendFailure",
            100 => "NotSettled",
            101 => "NeedCaptcha",
            102 => "GSLTDenied",
            103 => "GSOwnerDenied",
            104 => "InvalidItemType",
            105 => "IPBanned",
            106 => "GSLTExpired",
            107 => "InsufficientFunds",
            108 => "TooManyPending",
            109 => "NoSiteLicensesFound",
            110 => "WGNetworkSendExceeded",
            111 => "AccountNotFriends",
            112 => "LimitedUserAccount",
            113 => "CantRemoveItem",
            114 => "AccountDeleted",
            115 => "ExistingUserCancelledLicense",
            116 => "CommunityCooldown",
            117 => "NoLauncherSpecified",
            118 => "MustAgreeToSSA",
            119 => "LauncherMigrated",
            120 => "SteamRealmMismatch",
            121 => "InvalidSignature",
            122 => "ParseFailure",
            123 => "NoVerifiedPhone",
            124 => "InsufficientBattery",
            125 => "ChargerRequired",
            126 => "CachedCredentialInvalid",
            127 => "PhoneNumberIsVOIP",
            128 => "NotSupported",
            129 => "FamilySizeLimitExceeded",
            130 => "OfflineAppCacheInvalid",
            131 => "TryLater",
            _ => return None,
        })
    }
}

impl fmt::Display for EResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.name() {
            Some(n) => f.write_str(n),
            None => write!(f, "EResult({})", self.0),
        }
    }
}

impl fmt::Debug for EResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self, self.0)
    }
}

impl From<i32> for EResult {
    fn from(v: i32) -> Self {
        EResult(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_transient_eresults() {
        for code in [
            EResult::NO_CONNECTION,
            EResult::BUSY,
            EResult::TIMEOUT,
            EResult::SERVICE_UNAVAILABLE,
            EResult::PENDING,
            EResult::TRY_ANOTHER_CM,
            EResult::REMOTE_CALL_FAILED,
            EResult::RATE_LIMIT_EXCEEDED,
            EResult::TRY_LATER,
        ] {
            assert!(code.is_transient(), "expected {code} to be transient");
        }

        for code in [
            EResult::OK,
            EResult::FAIL,
            EResult::ACCESS_DENIED,
            EResult::INVALID_PASSWORD,
            EResult::FILE_NOT_FOUND,
            EResult::EXPIRED,
            EResult::REVOKED,
        ] {
            assert!(!code.is_transient(), "expected {code} not to be transient");
        }
    }
}
