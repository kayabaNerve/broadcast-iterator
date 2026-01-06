#![cfg_attr(docsrs, feature(doc_cfg))]
#![doc = include_str!("../README.md")]
#![no_std]

use core::{
  ops::Deref,
  cell::UnsafeCell,
  sync::atomic::{Ordering, AtomicUsize},
  pin::Pin,
  task::{Poll, Context},
  future::Future,
};

mod frozen_tick;

/// The underlying container/implementation for a broadcast iterator.
struct Underlying<I: Iterator> {
  iterator: UnsafeCell<I>,
  next_item: UnsafeCell<Option<I::Item>>,
  /*
    This uses the highest bit for the current tick (which uses wrapping arithmetic) and the low
    bits for the amount of remaining consumptions. The current tick is guaranteed to only be
    incremented, while the amount of remaining consumptions is guaranteed to never underflow.
  */
  tick_and_remaining_consumptions: AtomicUsize,
  consumers: AtomicUsize,
}

const TICK_BIT: usize = 1 << (usize::BITS - 1);
const REMAINING_CONSUMPTIONS_MASK: usize = !TICK_BIT;

impl<I: Iterator> Underlying<I> {
  /// Decrement the remaining amount of consumptions.
  ///
  /// This will advance the tick if this was the last remaining consumption _unless_
  /// an unsatisfied prerequesite was specified.
  ///
  /// The prerequesite is specified as a tick. If the current tick is _not_ equal to the
  /// prerequesite, the tick is not advanced. This allows a [`FrozenTick`] which freezes during a
  /// tick transition to not advance past the currently-transitioning tick twice, However, if when
  /// the [`FrozenTick`] unfreezes its tick, the prior-frozen tick should be advanced past, this
  /// will do so.
  ///
  /// This MUST only be called once for a remaining consumption (never underflowing the amount of
  /// remaining consumptions).
  fn decrement_remaining_consumptions(&self, prerequesite: Option<usize>) {
    let current_tick_and_prior_remaining_consumptions =
      self.tick_and_remaining_consumptions.fetch_sub(1, Ordering::AcqRel);
    let current_tick = current_tick_and_prior_remaining_consumptions & TICK_BIT;
    let prior_remaining_consumptions =
      current_tick_and_prior_remaining_consumptions & REMAINING_CONSUMPTIONS_MASK;
    debug_assert!(prior_remaining_consumptions != 0, "`remaining_consumptions` underflowed");

    let prerequesite = prerequesite.unwrap_or(current_tick);
    if (prior_remaining_consumptions == 1) && (prerequesite == current_tick) {
      self.tick();
    }
  }

  /// Advance the current tick.
  ///
  /// This MUST only be called once at any given moment, and no other references to `next_item` may
  /// be obtained/held while it executes. Generally, this is guaranteed by:
  /// - Tracking outstanding consumers
  /// - When the outstanding consumers is zero, meaning no further reads will occur, having the
  ///   task which _first_ caused this state for this tick to call this function.
  fn tick(&self) {
    unsafe {
      *self.next_item.get() = (*self.iterator.get()).next();
    }

    // Increment the tick and mark all existing consumers as needing to consume the new item
    let consumers = self.consumers.load(Ordering::Acquire);
    self.tick_and_remaining_consumptions.fetch_add(TICK_BIT | consumers, Ordering::Release);
  }
}
unsafe impl<I: Sync + Iterator> Sync for Underlying<I> where I::Item: Sync {}

/// An iterator whose items are broadcast to [`Consumer`]s.
///
/// This iterator is _eager_ and will always fetch the next item, even if it a consumer has yet to
/// request it.
pub struct BroadcastIterator<I: Iterator> {
  broadcast: Underlying<I>,
}

impl<I: Iterator> From<I> for BroadcastIterator<I> {
  fn from(mut iterator: I) -> Self {
    let next_item = iterator.next();
    BroadcastIterator {
      broadcast: Underlying {
        iterator: UnsafeCell::new(iterator),
        next_item: UnsafeCell::new(next_item),
        tick_and_remaining_consumptions: AtomicUsize::new(0),
        consumers: AtomicUsize::new(0),
      },
    }
  }
}

/// A consumer of a broadcast iterator.
pub struct Consumer<'broadcast, I: Iterator> {
  broadcast: &'broadcast Underlying<I>,
  consumed_tick: usize,
}

impl<I: Iterator> BroadcastIterator<I> {
  /// Create consumers which the underlying iterator will broadcast all its items to.
  ///
  /// This returns an iterator of length `consumers`, yielding each requested [`Consumer`].
  ///
  /// This will panic if the amount of consumers exceeds the amount which may be safely counted
  /// (`usize::MAX >> 2`).
  pub fn consumers(&mut self, consumers: usize) -> impl Iterator<Item = Consumer<'_, I>> {
    /*
      As each consumer may freeze the tick, doing so with an additional (ephemeral) consumption,
      each consumer needs the capacity for two consumptions, limiting the amount of consumers to
      half the amount of consumptions we're able to track.
    */
    const MAX_CONSUMERS: usize = REMAINING_CONSUMPTIONS_MASK >> 1;
    assert!(consumers <= MAX_CONSUMERS, "`consumers` exceeds amount able to be safely counted");
    self.broadcast.tick_and_remaining_consumptions = AtomicUsize::new(consumers);
    self.broadcast.consumers = AtomicUsize::new(consumers);

    let broadcast = &self.broadcast;
    core::iter::repeat_with(move || Consumer { broadcast, consumed_tick: TICK_BIT })
      .take(consumers)
  }
}

impl<I: Iterator> Underlying<I> {
  fn tick_relaxed(&self) -> usize {
    self.tick_and_remaining_consumptions.load(Ordering::Relaxed) & TICK_BIT
  }
}

impl<I: Iterator> Drop for Consumer<'_, I> {
  /// If a consumer is dropped while a tick is being advanced, this will spin until the tick is
  /// advanced.
  fn drop(&mut self) {
    let frozen_tick = self.broadcast.freeze_tick();

    // Spin until the current tick is the frozen tick
    let mut tick;
    while {
      tick = self.broadcast.tick_relaxed();
      tick != frozen_tick.frozen_tick()
    } {
      core::hint::spin_loop();
    }

    self.broadcast.consumers.fetch_sub(1, Ordering::Release);
    /*
      If we haven't already consumed this tick, do so now.

      We needed to freeze the tick, and ensure we weren't mid-advancement, to ensure that whether
      we've consumed the fetched tick doesn't tear with regard to whether we've consumed the
      current tick.
    */
    if self.consumed_tick != tick {
      self.broadcast.decrement_remaining_consumptions(None);
    }
  }
}

/// A guard around a broadcasted value.
///
/// When dropped, this will release a reference count on the underlying item as stored within the
/// broadcast iterator.
pub struct BroadcastGuard<'broadcast, I: Iterator> {
  broadcast: &'broadcast Underlying<I>,
}

impl<I: Iterator> Deref for BroadcastGuard<'_, I> {
  type Target = Option<I::Item>;
  fn deref(&self) -> &Self::Target {
    unsafe { &*self.broadcast.next_item.get() }
  }
}

impl<'broadcast, I: Iterator> Future for Consumer<'broadcast, I> {
  type Output = BroadcastGuard<'broadcast, I>;

  /// Fetch the next item from the broadcast iterator.
  ///
  /// This will return [`Poll::Pending`] if the current item has not yet been consumed by all
  /// consumers.
  fn poll(mut self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Self::Output> {
    let next_tick_to_consume = self.consumed_tick.wrapping_add(TICK_BIT);
    if next_tick_to_consume != (self.broadcast.tick_relaxed()) {
      return Poll::Pending;
    }

    // This transfers responsibility for decrementing the remaining consumptions to the guard
    self.consumed_tick = next_tick_to_consume;
    Poll::Ready(BroadcastGuard { broadcast: self.broadcast })
  }
}

impl<I: Iterator> Drop for BroadcastGuard<'_, I> {
  fn drop(&mut self) {
    self.broadcast.decrement_remaining_consumptions(None);
  }
}
