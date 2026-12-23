// SPDX-License-Identifier: Apache-2.0
//! Compatibility exports for the shared telephone-event codec.
pub use flowcat_core::sip::rfc4733::*;

#[cfg(test)]
mod tests {
    use super::*;

    /// The 16 DTMF symbols in event-code order.
    fn all_symbols() -> Vec<DtmfSymbol> {
        let mut v: Vec<DtmfSymbol> = (0u8..=9).map(DtmfSymbol::Digit).collect();
        v.push(DtmfSymbol::Star);
        v.push(DtmfSymbol::Pound);
        v.extend(['A', 'B', 'C', 'D'].map(DtmfSymbol::Letter));
        v
    }

    #[test]
    fn all_16_symbols_encode_decode_round_trip() {
        for (i, sym) in all_symbols().into_iter().enumerate() {
            assert_eq!(sym.event_code() as usize, i, "event code ordering");
            let payload = encode_event(sym, true, 10, 1600);
            let ev = decode_event(&payload).expect("valid payload decodes");
            assert_eq!(ev.symbol, sym);
            assert!(ev.end);
            assert_eq!(ev.volume, 10);
            assert_eq!(ev.duration, 1600);
        }
    }

    #[test]
    fn char_round_trip_for_all_16() {
        for c in "0123456789*#ABCD".chars() {
            let sym = DtmfSymbol::from_char(c).unwrap();
            assert_eq!(sym.to_char(), c);
        }
        // Lowercase letters normalize to uppercase.
        assert_eq!(DtmfSymbol::from_char('a'), Some(DtmfSymbol::Letter('A')));
        // Non-DTMF chars reject.
        assert_eq!(DtmfSymbol::from_char('E'), None);
        assert_eq!(DtmfSymbol::from_char('z'), None);
    }

    #[test]
    fn end_bit_and_duration_encode_correctly() {
        // Not-end, volume 0, duration 0x0140 = 320.
        let p = encode_event(DtmfSymbol::Digit(5), false, 0, 0x0140);
        assert_eq!(p, [5, 0x00, 0x01, 0x40]);
        let ev = decode_event(&p).unwrap();
        assert!(!ev.end);
        assert_eq!(ev.duration, 320);

        // End bit set with volume 63.
        let p2 = encode_event(DtmfSymbol::Pound, true, 63, 800);
        assert_eq!(p2[0], 11);
        assert_eq!(p2[1], 0x80 | 0x3F);
        assert_eq!(decode_event(&p2).unwrap().symbol, DtmfSymbol::Pound);
    }

    #[test]
    fn volume_is_masked_to_six_bits() {
        // volume 0xFF must not leak into the E/R bits.
        let p = encode_event(DtmfSymbol::Digit(1), false, 0xFF, 0);
        assert_eq!(p[1] & 0x80, 0, "E bit must stay clear");
        assert_eq!(p[1] & 0x3F, 0x3F);
        assert_eq!(decode_event(&p).unwrap().volume, 0x3F);
    }

    #[test]
    fn decode_rejects_malformed_payloads() {
        assert_eq!(decode_event(&[]), None);
        assert_eq!(decode_event(&[1, 2, 3]), None); // too short
        assert_eq!(decode_event(&[1, 2, 3, 4, 5]), None); // too long
        assert_eq!(decode_event(&[16, 0, 0, 0]), None); // event code 16 = out of grid
        assert_eq!(decode_event(&[255, 0, 0, 0]), None);
    }

    #[test]
    fn keypad_entry_round_trip_for_12() {
        use flowcat_core::KeypadEntry::*;
        for k in [
            Zero, One, Two, Three, Four, Five, Six, Seven, Eight, Nine, Star, Pound,
        ] {
            let sym = DtmfSymbol::from_keypad_entry(k);
            assert_eq!(sym.to_keypad_entry(), Some(k));
        }
        // A–D have no core KeypadEntry.
        for c in ['A', 'B', 'C', 'D'] {
            assert_eq!(DtmfSymbol::Letter(c).to_keypad_entry(), None);
        }
    }
}
