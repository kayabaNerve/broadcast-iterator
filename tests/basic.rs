//! Tests basic functionality of [`BroadcastIterator`].

use broadcast_iterator::BroadcastIterator;

#[test]
fn basic() {
  fn unwrap_ready<F: Future>(fut: &mut F) -> F::Output {
    use core::task::{Poll, Waker, Context};
    match F::poll(core::pin::pin!(fut), &mut Context::from_waker(Waker::noop())) {
      Poll::Ready(value) => value,
      Poll::Pending => panic!("`Future` unexpectedly yielded `Pending`"),
    }
  }

  let mut broadcast_iterator = BroadcastIterator::from([1, 2, 3].into_iter());

  let mut consumers = broadcast_iterator.consumers(2);
  let mut consumer_one = consumers.next().unwrap();
  let mut consumer_two = consumers.next().unwrap();

  assert_eq!(*unwrap_ready(&mut consumer_one), Some(1));
  assert_eq!(*unwrap_ready(&mut consumer_two), Some(1));

  assert_eq!(*unwrap_ready(&mut consumer_one), Some(2));
  assert_eq!(*unwrap_ready(&mut consumer_two), Some(2));

  assert_eq!(*unwrap_ready(&mut consumer_one), Some(3));
  assert_eq!(*unwrap_ready(&mut consumer_two), Some(3));

  assert_eq!(*unwrap_ready(&mut consumer_one), None);
  assert_eq!(*unwrap_ready(&mut consumer_two), None);
}
