//! Compressed radix counts. Each branch splits on the highest differing
//! timestamp bit. Even a jump across millions of due deadlines visits at
//! most 64 branches. An empty root has count zero.
use crate::Timestamp;

#[derive(Default)]
pub(crate) struct Deadlines {
    split: u64,
    count: usize,
    children: Option<Box<(Self, Self)>>,
}
impl Deadlines {
    pub fn adjust(&mut self, t: Timestamp, by: isize) {
        if self.count == 0 {
            self.split = t.0;
            self.count = 0usize.saturating_add_signed(by);
            return;
        }
        let diff = t.0 ^ self.split;
        let branch_bit = if self.children.is_some() {
            self.split & self.split.wrapping_neg()
        } else {
            0
        };
        if diff.leading_zeros() < branch_bit.leading_zeros() {
            if by < 0 {
                return;
            }
            let bit = 1u64 << diff.ilog2();
            let split = (t.0 & !(bit - 1)) | bit;
            let other = Self {
                split: t.0,
                count: by as usize,
                children: None,
            };
            let old = std::mem::take(self);
            self.count = old.count + other.count;
            self.split = split;
            self.children = Some(Box::new(if t.0 < split {
                (other, old)
            } else {
                (old, other)
            }));
        } else if let Some(pair) = &mut self.children {
            if t.0 < self.split {
                pair.0.adjust(t, by);
            } else {
                pair.1.adjust(t, by);
            }
            self.count = pair.0.count + pair.1.count;
            if pair.0.count == 0 {
                *self = std::mem::take(&mut pair.1);
            } else if pair.1.count == 0 {
                *self = std::mem::take(&mut pair.0);
            }
        } else {
            self.count = self.count.saturating_add_signed(by);
        }
    }
    pub fn through(&self, t: Timestamp) -> usize {
        match &self.children {
            Some(pair) if t.0 < self.split => pair.0.through(t),
            Some(pair) => pair.0.count + pair.1.through(t),
            None if t.0 >= self.split => self.count,
            None => 0,
        }
    }
    // Zero, when present, is the leftmost leaf. Its successor is the
    // minimum of its sibling subtree. Only one path can contain zero.
    pub fn first_positive(&self) -> Option<Timestamp> {
        match &self.children {
            Some(pair) => pair.0.first_positive().or_else(|| pair.1.first()),
            None => self.first().filter(|t| t.0 != 0),
        }
    }

    pub fn first(&self) -> Option<Timestamp> {
        match &self.children {
            Some(pair) => pair.0.first(),
            None => (self.count != 0).then_some(Timestamp(self.split)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    proptest! {
        #[test]
        fn rank_survives_high_bit_and_removals(values in prop::collection::vec(any::<u64>(),1..120)){
            let mut tree=Deadlines::default();
            let mut all=vec![0,0,u64::MAX,1<<63];
            all.extend(values);
            for &v in &all{tree.adjust(Timestamp(v),1);}
            while let Some(v)=all.pop(){
                tree.adjust(Timestamp(v),-1);
                prop_assert_eq!(tree.first_positive(),all.iter().copied().filter(|&n| n>0).min().map(Timestamp));
                prop_assert_eq!(tree.first(),all.iter().min().copied().map(Timestamp));
                prop_assert_eq!(tree.through(Timestamp(v)),all.iter().filter(|&&n|n<=v).count());
            }
        }
    }
}
