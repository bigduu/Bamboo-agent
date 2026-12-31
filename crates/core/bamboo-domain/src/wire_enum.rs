/// Declare a unit enum whose serde and runtime spellings are identical.
/// An optional reverse lookup is exact. Keep aliases and normalization in
/// their own parsers so they cannot change the accepted wire format.
#[doc(hidden)]
#[macro_export]
macro_rules! wire_enum {
    (
        $(#[$attr:meta])*
        pub enum $name:ident {
            $($(#[$meta:meta])* $variant:ident => $wire:literal,)+
        }
        $(pub fn $lookup:ident;)?
    ) => {
        $(#[$attr])*
        pub enum $name {
            $($(#[$meta])* #[serde(rename = $wire)] $variant,)+
        }

        impl $name {
            pub fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $wire,)+
                }
            }

            $crate::wire_enum!(@lookup ($($lookup)?) $($variant => $wire,)+);
        }
    };
    (@lookup () $($rest:tt)*) => {};
    (@lookup ($lookup:ident) $($variant:ident => $wire:literal,)+) => {
        pub fn $lookup(value: &str) -> Option<Self> {
            match value {
                $($wire => Some(Self::$variant),)+
                _ => None,
            }
        }
    };
}
