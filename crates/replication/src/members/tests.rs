use super::*;

fn add(id: u64, address: &str) -> MemberChange {
    MemberChange::Add {
        id,
        address: address.to_owned(),
    }
}

/// Voters 1, 2 and 3 at `n1:7000` and so on, as a cluster begins.
fn three() -> MemberTable {
    let member = |id: u64| Member {
        id,
        role: MemberRole::Voter,
        address: format!("n{id}:7000"),
    };
    MemberTable::new(0, 0, (1..=3).map(member).collect()).unwrap()
}

#[test]
fn a_table_of_ids_begins_at_epoch_zero_with_the_highest_of_them() {
    let table = MemberTable::from_ids(&[3, 1, 2], &[7]);
    assert_eq!((table.epoch(), table.highest_id()), (0, 7));
    assert_eq!(table.voters(), [1, 2, 3]);
    assert_eq!(table.learners(), [7]);
    assert_eq!(table.ids(), Members::new(&[1, 2, 3], &[7]));
    assert!(table.is_voter(2) && !table.is_learner(2));
    assert!(table.is_learner(7) && !table.is_voter(7));
    assert!(table.contains(7) && !table.contains(4));
    assert_eq!(table.to_string(), "epoch 0, highest id 7: 1 2 3 7(learner)");

    let empty = MemberTable::default();
    assert!(empty.is_empty());
    assert_eq!(empty, MemberTable::from_ids(&[], &[]));
    assert_eq!(empty.ids(), Members::default());
}

#[test]
fn a_table_is_not_made_of_members_that_no_cluster_has() {
    let member = |id: u64, address: &str| Member {
        id,
        role: MemberRole::Voter,
        address: address.to_owned(),
    };
    assert!(MemberTable::new(0, 0, vec![member(1, ""), member(1, "")]).is_none());
    assert!(MemberTable::new(0, 0, vec![member(0, "")]).is_none());
    let long = "a".repeat(MAX_ADDRESS_LEN + 1);
    assert!(MemberTable::new(0, 0, vec![member(1, &long)]).is_none());
    let many = (1..=MAX_MEMBERS as u64 + 1)
        .map(|id| member(id, ""))
        .collect();
    assert!(MemberTable::new(0, 0, many).is_none());
    // The highest id is at least that of a member.
    let table = MemberTable::new(4, 2, vec![member(5, "a")]).unwrap();
    assert_eq!((table.epoch(), table.highest_id()), (4, 5));
    let table = MemberTable::new(4, 9, vec![member(5, "a")]).unwrap();
    assert_eq!(table.highest_id(), 9);
}

#[test]
fn every_change_moves_the_epoch_and_only_an_added_id_moves_the_highest() {
    let table = three();
    let added = table.change(&add(4, "n4:7000")).unwrap();
    assert_eq!((added.epoch(), added.highest_id()), (1, 4));
    assert_eq!(added.learners(), [4]);
    assert_eq!(added.get(4).unwrap().address, "n4:7000");

    let promoted = added.change(&MemberChange::Promote { id: 4 }).unwrap();
    assert_eq!((promoted.epoch(), promoted.highest_id()), (2, 4));
    assert_eq!(promoted.voters(), [1, 2, 3, 4]);

    let removed = promoted.change(&MemberChange::Remove { id: 4 }).unwrap();
    assert_eq!((removed.epoch(), removed.highest_id()), (3, 4));
    assert_eq!(removed.members(), table.members());
    // The table it was made from is as it was.
    assert_eq!(table, three());
}

#[test]
fn an_id_is_never_used_again() {
    let table = three();
    let used = |id: u64, highest: u64| Err(MemberError::IdUsed { id, highest });
    assert_eq!(table.change(&add(3, "x")), used(3, 3));
    assert_eq!(table.change(&add(2, "x")), used(2, 3));
    let table = table.change(&MemberChange::Remove { id: 3 }).unwrap();
    assert_eq!(table.change(&add(3, "x")), used(3, 3));
    let table = table.change(&add(9, "n9:7000")).unwrap();
    let table = table.change(&MemberChange::Remove { id: 9 }).unwrap();
    assert_eq!(table.voters(), [1, 2]);
    for id in 3..=9 {
        assert_eq!(table.change(&add(id, "x")), used(id, 9), "id {id}");
    }
    assert!(table.change(&add(10, "x")).is_ok());
    let message = table.change(&add(3, "x")).unwrap_err().to_string();
    assert_eq!(
        message,
        "node id 3 is not above the highest id this cluster has had (9); ids are never reused. \
         The lowest free id is 10"
    );
}

#[test]
fn the_last_id_there_is_is_not_taken_and_no_sum_runs_over() {
    let table = three();
    let last = u64::MAX;
    assert_eq!(
        table.change(&add(last, "x")),
        Err(MemberError::IdTooHigh(last))
    );
    assert_eq!(
        MemberError::IdTooHigh(last).to_string(),
        "node id 18446744073709551615 is the highest id there is, and would leave none for a \
         node after it"
    );
    // The one below it is the last that is taken, and after it none is.
    let table = table.change(&add(last - 1, "n:7000")).unwrap();
    assert_eq!(table.highest_id(), last - 1);
    let table = table
        .change(&MemberChange::Remove { id: last - 1 })
        .unwrap();
    let error = table.change(&add(4, "x")).unwrap_err();
    assert_eq!(
        error.to_string(),
        "node id 4 is not above the highest id this cluster has had (18446744073709551614); \
         ids are never reused. No id is free"
    );
    assert_eq!(
        table.change(&add(last, "x")),
        Err(MemberError::IdTooHigh(last))
    );
    // A table that was read with the last id as its highest says so too.
    let read = MemberTable::new(0, last, table.members().to_vec()).unwrap();
    let error = read.change(&add(last, "x")).unwrap_err();
    assert!(error.to_string().ends_with("No id is free"), "{error}");
    assert_eq!(lowest_free(3), Some(4));
    assert_eq!(lowest_free(last - 2), Some(last - 1));
    assert_eq!(lowest_free(last - 1), None);
    assert_eq!(lowest_free(last), None);
}

#[test]
fn a_change_that_does_not_fit_is_refused_and_says_why() {
    let table = three().change(&add(4, "n4:7000")).unwrap();
    let cases = [
        (add(0, "x"), MemberError::NoId),
        (add(5, "n2:7000"), MemberError::AddressUsed { by: 2 }),
        (add(5, "n4:7000"), MemberError::AddressUsed { by: 4 }),
        (add(5, &"a".repeat(300)), MemberError::AddressTooLong(300)),
        (MemberChange::Promote { id: 2 }, MemberError::NotLearner(2)),
        (MemberChange::Promote { id: 9 }, MemberError::NotLearner(9)),
        (MemberChange::Remove { id: 9 }, MemberError::NotMember(9)),
    ];
    for (change, error) in cases {
        assert_eq!(table.change(&change), Err(error), "{change:?}");
    }
    // Members without addresses do not share one.
    let bare = MemberTable::from_ids(&[1, 2], &[]);
    assert!(bare.change(&add(3, "")).is_ok());

    // The last voter stays, whatever learners there are.
    let one = MemberTable::from_ids(&[1], &[2]);
    let last = one.change(&MemberChange::Remove { id: 1 });
    assert_eq!(last, Err(MemberError::LastVoter(1)));
    assert!(one.change(&MemberChange::Remove { id: 2 }).is_ok());

    let mut full = MemberTable::from_ids(&[1], &[]);
    for id in 2..=MAX_MEMBERS as u64 {
        full = full.change(&add(id, "")).unwrap();
    }
    assert_eq!(full.change(&add(100, "")), Err(MemberError::Full));
}

#[test]
fn a_node_is_a_member_removed_or_not_known_yet() {
    let table = three()
        .change(&add(5, "n5:7000"))
        .unwrap()
        .change(&MemberChange::Remove { id: 2 })
        .unwrap();
    assert_eq!(table.standing(1), Standing::Member(MemberRole::Voter));
    assert_eq!(table.standing(5), Standing::Member(MemberRole::Learner));
    // Removed, and an id that was passed over: neither can be a member.
    assert_eq!(table.standing(2), Standing::Removed);
    assert_eq!(table.standing(4), Standing::Removed);
    assert_eq!(table.standing(6), Standing::Unknown);
    // A node that joins knows nobody and takes everybody.
    let empty = MemberTable::default();
    assert_eq!(empty.standing(1), Standing::Unknown);
}

#[test]
fn a_table_follows_another_by_the_one_change_between_them() {
    let table = three();
    let steps = [
        add(4, "n4:7000"),
        MemberChange::Promote { id: 4 },
        MemberChange::Remove { id: 1 },
        add(5, "n5:7000"),
        MemberChange::Remove { id: 5 },
        MemberChange::Remove { id: 3 },
    ];
    let mut behind = table.clone();
    for step in steps {
        let ahead = behind.change(&step).unwrap();
        assert_eq!(
            behind.follow(&ahead),
            Follow::Change(step.clone()),
            "{step:?}"
        );
        // Nothing to do when it is there, and nothing when it is ahead.
        assert_eq!(ahead.follow(&ahead), Follow::Nothing);
        assert_eq!(ahead.follow(&behind), Follow::Nothing);
        behind = ahead;
    }
    assert_eq!(behind.voters(), [2, 4]);
}

#[test]
fn tables_more_than_one_change_apart_have_diverged() {
    let table = three();
    let one = table.change(&add(4, "n4:7000")).unwrap();
    let two = one.change(&MemberChange::Promote { id: 4 }).unwrap();
    assert_eq!(table.follow(&two), Follow::Diverged);
    // As many changes, and not the same ones.
    let other = table.change(&add(4, "elsewhere:1")).unwrap();
    assert_eq!(one.follow(&other), Follow::Diverged);
    let removed = table.change(&MemberChange::Remove { id: 3 }).unwrap();
    assert_eq!(one.follow(&removed), Follow::Diverged);
    // One epoch on, and more than one change in it.
    let members = vec![
        Member {
            id: 1,
            role: MemberRole::Voter,
            address: "n1:7000".to_owned(),
        },
        Member {
            id: 4,
            role: MemberRole::Learner,
            address: "n4:7000".to_owned(),
        },
    ];
    let forged = MemberTable::new(1, 4, members).unwrap();
    assert_eq!(table.follow(&forged), Follow::Diverged);
    // One epoch on, the right members, and a highest id no change makes.
    let forged = MemberTable::new(1, 9, one.members().to_vec()).unwrap();
    assert_eq!(table.follow(&forged), Follow::Diverged);
    // A node that joins has no table to bring anywhere.
    assert_eq!(MemberTable::default().follow(&two), Follow::Diverged);
    assert_eq!(two.follow(&MemberTable::default()), Follow::Nothing);
}

#[test]
fn a_table_reads_back_from_its_bytes() {
    let tables = [
        MemberTable::default(),
        three(),
        MemberTable::from_ids(&[1, 2], &[9]),
        three()
            .change(&add(7, "[2001:db8::1]:7000"))
            .unwrap()
            .change(&MemberChange::Remove { id: 2 })
            .unwrap(),
    ];
    for table in tables {
        let bytes = table.to_bytes();
        assert_eq!(MemberTable::decode(&bytes), Some(table.clone()), "{table}");
        // Every cut and every byte behind it is refused.
        for cut in 0..bytes.len() {
            assert_eq!(MemberTable::decode(&bytes[..cut]), None, "cut at {cut}");
        }
        let mut longer = bytes.clone();
        longer.push(0);
        assert_eq!(MemberTable::decode(&longer), None);
    }
    let bytes = three().to_bytes();
    assert_eq!(bytes.len(), 20 + 3 * (11 + "n1:7000".len()));
    assert_eq!(bytes[..8], 0u64.to_le_bytes());
    assert_eq!(bytes[8..16], 3u64.to_le_bytes());
    assert_eq!(bytes[16..20], 3u32.to_le_bytes());
}

#[test]
fn bytes_that_are_no_table_are_refused() {
    let table = three();
    let bytes = table.to_bytes();
    let member = 11 + "n1:7000".len();
    let with = |at: usize, value: &[u8]| {
        let mut bytes = bytes.clone();
        bytes[at..at + value.len()].copy_from_slice(value);
        bytes
    };
    let cases = [
        ("a role that is none", with(20 + 8, &[2])),
        ("the id 0", with(20, &0u64.to_le_bytes())),
        ("ids out of order", with(20 + member, &1u64.to_le_bytes())),
        ("an id above the highest", with(8, &2u64.to_le_bytes())),
        ("more members than there are", with(16, &4u32.to_le_bytes())),
        (
            "more members than a table has",
            with(16, &1000u32.to_le_bytes()),
        ),
        ("an address that is not text", with(20 + 11, &[0xff])),
        (
            "an address longer than the bytes",
            with(20 + 9, &900u16.to_le_bytes()),
        ),
    ];
    for (what, bytes) in cases {
        assert_eq!(MemberTable::decode(&bytes), None, "{what}");
    }
}
