use super::*;

/// A RAII guard for a tick which has been frozen.
///
/// The frozen tick may not be the current tick. Instead, it is a tick which either is or is in the
/// process of becoming the current tick and will not be advanced past while this lock is held.
///
/// Dropping this will unfreeze the tick.
pub(super) struct FrozenTick<'broadcast, I: Iterator> {
  frozen_tick: usize,
  broadcast: &'broadcast Underlying<I>,
}
impl<I: Iterator> FrozenTick<'_, I> {
  pub(super) fn frozen_tick(&self) -> usize {
    self.frozen_tick
  }
}
impl<I: Iterator> Underlying<I> {
  /// Freeze a tick.
  ///
  /// This will return the tick which was successfully frozen and a guard for it.
  pub(super) fn freeze_tick(&self) -> FrozenTick<'_, I> {
    /*
      We freeze the tick by incrementing the amount of remaining consumptions. As there is no
      corresponding consumer, this will prevent `remaining_consumptions == 0` from occuring,
      freezing the tick.
    */
    let tick_and_prior_remaining_consumptions = self
      .tick_and_remaining_consumptions
      .fetch_add(1 & REMAINING_CONSUMPTIONS_MASK, Ordering::AcqRel);
    let current_tick = tick_and_prior_remaining_consumptions & TICK_BIT;
    let prior_remaining_consumptions =
      tick_and_prior_remaining_consumptions & REMAINING_CONSUMPTIONS_MASK;

    /*
      If `prior_remaining_consumptions` is zero, then the action which caused it to equal zero is
      expected to now advance the tick, which it is presumably in the middle of doing. Accordingly,
      the current tick will become the next tick, so we should advance our view of the tick as
      well.

      The only edge case would be if there are no consumers at all, but then this function wouldn't
      have been called.
    */
    let frozen_tick = if prior_remaining_consumptions == 0 {
      current_tick.wrapping_add(TICK_BIT)
    } else {
      current_tick
    };

    FrozenTick { frozen_tick, broadcast: self }
  }
}
impl<I: Iterator> Drop for FrozenTick<'_, I> {
  fn drop(&mut self) {
    // We froze the tick by incrementing the amount of remaining consumptions.
    // Here, we decrement the amount of remaining consumptions to un-freeze the tick.
    self.broadcast.decrement_remaining_consumptions(Some(self.frozen_tick));
  }
}
