use super::*;

async fn stage(store: &HookStore, keys: &[String]) {
    for key in keys {
        store
            .inner
            .put(&Path::from(key.as_str()), PutPayload::from_static(b"row\n"))
            .await
            .unwrap();
    }
}

/// Pins that the lister packs and publishes in the order the store lists,
/// which it neither sorts nor collects first.
#[test]
fn the_lister_publishes_in_the_order_the_store_lists() {
    let rt = runtime();
    let store = HookStore {
        reverse_list: true,
        ..HookStore::default()
    };
    let keys: Vec<String> = ["a", "b", "c"]
        .iter()
        .map(|k| format!("data/{k}"))
        .collect();
    rt.block_on(stage(&store, &keys));
    let (feed, script) = spate_test::scripted_feed();
    rt.block_on(lister(Arc::new(store), Arc::new(feed)).run())
        .unwrap();
    assert_eq!(
        members(&script.published()),
        [["data/c", "data/b", "data/a"]]
    );
}

/// A feed that leaves every publish unsettled until the test settles it,
/// and records the most it held unsettled at once.
#[derive(Default)]
struct HoldingFeed {
    held: Mutex<VecDeque<Confirmer>>,
    published: Mutex<usize>,
    most_held: Mutex<usize>,
}

impl Feed for HoldingFeed {
    fn component_type(&self) -> &str {
        "holding"
    }
    fn set_waker(&self, _waker: FeedWaker) {}
    fn receive(&self, _max: usize) -> Result<Vec<Delivery>, FeedError> {
        Ok(Vec::new())
    }
    fn renew(&self, _receipt: Receipt) -> Result<(), FeedError> {
        Ok(())
    }
    fn acknowledge(&self, _receipt: Receipt) -> Result<(), FeedError> {
        Ok(())
    }
    fn fail(&self, _receipt: Receipt, _reason: &str) -> Result<(), FeedError> {
        Ok(())
    }
    fn publish(&self, _unit: Unit) -> Confirmation {
        let (confirmer, confirmation) = confirmation();
        let mut held = self.held.lock().unwrap();
        held.push_back(confirmer);
        *self.published.lock().unwrap() += 1;
        let mut most = self.most_held.lock().unwrap();
        *most = (*most).max(held.len());
        confirmation
    }
}

/// Pins that the lister leaves at most `LISTER_IN_FLIGHT` publishes
/// unconfirmed over a listing larger than that, and finishes once the
/// rest are confirmed.
#[test]
fn the_lister_keeps_at_most_its_window_of_publishes_unconfirmed() {
    let rt = runtime();
    let store = HookStore::default();
    let total = LISTER_IN_FLIGHT + 8;
    let keys: Vec<String> = (0..total).map(|i| format!("data/{i:03}")).collect();
    rt.block_on(stage(&store, &keys));
    let feed = Arc::new(HoldingFeed::default());
    let mut lister = lister(Arc::new(store), Arc::clone(&feed) as Arc<dyn Feed>);
    // The objects' size, so each is a unit of its own.
    lister.packing.target_bytes = 4;
    let run = rt.spawn(lister.run());

    let mut settled = 0;
    while settled < total {
        spate_test::wait_until(HANG, "the lister fills its window or ends", || {
            let held = feed.held.lock().unwrap().len();
            held == LISTER_IN_FLIGHT || *feed.published.lock().unwrap() == total
        });
        // Settle the oldest; the lister waits on it before its next
        // publish.
        if let Some(oldest) = feed.held.lock().unwrap().pop_front() {
            oldest.confirm();
            settled += 1;
        }
    }
    rt.block_on(run).unwrap().unwrap();
    assert_eq!(*feed.published.lock().unwrap(), total);
    assert_eq!(*feed.most_held.lock().unwrap(), LISTER_IN_FLIGHT);
}
