use rusteron_archive::*;
use std::cell::{Cell, RefCell};
use std::rc::Rc;

struct State {
    calls: Rc<Cell<usize>>,
    messages: Rc<RefCell<Vec<String>>>,
}

impl AeronErrorHandlerCallback for State {
    fn handle_aeron_error_handler(&mut self, _: i32, message: &str) {
        self.calls.set(self.calls.get() + 1);
        self.messages.borrow_mut().push(message.to_owned());
    }
}

#[test]
fn native_invocation_uses_retained_state_and_locked_handlers_reject_replacement() {
    let context = AeronArchiveContext::new().unwrap();
    let calls = Rc::new(Cell::new(0));
    let messages = Rc::new(RefCell::new(Vec::new()));
    let weak = Rc::downgrade(&calls);
    let handler = context
        .set_error_handler(Some(State {
            calls,
            messages: messages.clone(),
        }))
        .unwrap()
        .unwrap();
    let guard = handler.lock();
    assert!(context.set_error_handler::<State>(None).is_err());
    drop(guard);
    context.invoke_error_handler(123, 7, c"before dropping the returned handler");
    assert_eq!(handler.lock().calls.get(), 1);
    drop(handler);
    context.invoke_error_handler(456, 7, c"after dropping the returned handler");
    assert_eq!(weak.upgrade().unwrap().get(), 2);
    assert!(messages.borrow()[1].ends_with("after dropping the returned handler"));
    context.set_error_handler::<State>(None).unwrap();
    assert!(weak.upgrade().is_none());
}

#[test]
fn native_context_copies_keep_replaced_callback_state_alive() {
    let context = AeronArchiveContext::new().unwrap();
    let calls = Rc::new(Cell::new(0));
    let messages = Rc::new(RefCell::new(Vec::new()));
    let weak = Rc::downgrade(&calls);
    context.set_error_handler(Some(State { calls, messages })).unwrap();
    let first = AeronArchivePersistentSubscriptionContext::new().unwrap();
    let second = AeronArchivePersistentSubscriptionContext::new().unwrap();
    first.set_archive_context(&context).unwrap();
    second.set_archive_context(&context).unwrap();
    context.set_error_handler::<State>(None).unwrap();
    drop(context);
    assert!(weak.upgrade().is_some());
    drop(first);
    assert!(weak.upgrade().is_some());
    drop(second);
    assert!(weak.upgrade().is_none());
}
