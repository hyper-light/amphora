//! Amphora (QT.5, PL.5, W3-5): multi-hop and cyclic RPT+ cascade predicate transfer codegen
//! (`optimizer/predicate_transfer.rs`). Emits upstream build stages in strict topological order
//! before a target table's scan or hash build, reusing dominating filters across loops and
//! materialized build subplans so each source relation is scanned at most once per statement.

use super::*;
use crate::translate::expr::comparison_affinity;
use crate::translate::plan::HashJoinKey;
use crate::vdbe::bloom_filter::FilterSizing;
use crate::vdbe::insn::{FilterInitData, FilterInitOutput, FilterSealData};

/// A built cascade filter ready to be probed at a target table or downstream transfer stage.
pub(super) struct StarProbe {
    cursor_id: CursorID,
    keys: Vec<HashJoinKey>,
    affinities: String,
}

fn key_affinities(
    keys: &[HashJoinKey],
    table_references: &TableReferences,
    predicates: &[WhereTerm],
) -> String {
    keys.iter()
        .map(|key| {
            comparison_affinity(
                key.get_build_expr(predicates),
                key.get_probe_expr(predicates),
                Some(table_references),
                None,
            )
            .aff_mask()
        })
        .collect()
}

/// Emit any unbuilt topological RPT+ transfer stages feeding `target_idx`, once per statement,
/// and return the ordered cascade probes `target_idx` checks per row.
pub(super) fn emit_builds(
    program: &mut ProgramBuilder,
    t_ctx: &TranslateCtx,
    table_references: &TableReferences,
    predicates: &[WhereTerm],
    target_idx: usize,
) -> Result<Vec<StarProbe>> {
    let transfer = table_references.predicate_transfer();
    let Some(target_filter_ids) = transfer.probes_for(target_idx) else {
        return Ok(Vec::new());
    };
    if target_filter_ids.is_empty() {
        return Ok(Vec::new());
    }
    let Some(scope_id) = table_references
        .joined_tables()
        .first()
        .map(|t| t.internal_id)
    else {
        return Ok(Vec::new());
    };

    // Outermost loop (join_index == 0) executes unconditionally for this plan/subplan, so stages
    // emitted here dominate every inner loop and subsequent main-plan read in the same scope.
    let at_outermost_loop = t_ctx
        .labels_main_loop
        .iter()
        .all(|labels| !program.is_label_resolved(labels.loop_start));

    let num_filters = transfer.filters.len();
    let num_stages = transfer.stages.len();

    // Preload any filters already built at a dominating site in this query scope.
    let mut filter_cursors: Vec<Option<CursorID>> = (0..num_filters)
        .map(|fid| program.transfer_filter_cursor(scope_id, fid))
        .collect();

    // Iteratively determine the transitive subset of stages needed for `target_filter_ids`
    // (single reverse pass over topologically ordered `transfer.stages`, zero recursion).
    let mut needed_filter = vec![false; num_filters];
    for &fid in target_filter_ids {
        if let Some(slot) = needed_filter.get_mut(fid) {
            *slot = true;
        }
    }
    let mut needed_stage = vec![false; num_stages];
    for s_idx in (0..num_stages).rev() {
        let Some(stage) = transfer.stages.get(s_idx) else {
            continue;
        };
        let needs_unbuilt_output = stage.output_filter_ids.iter().any(|&fid| {
            needed_filter.get(fid).copied().unwrap_or(false)
                && filter_cursors.get(fid).copied().flatten().is_none()
        });
        if !needs_unbuilt_output {
            continue;
        }
        if let Some(slot) = needed_stage.get_mut(s_idx) {
            *slot = true;
        }
        for &in_fid in &stage.incoming_filter_ids {
            if let Some(slot) = needed_filter.get_mut(in_fid) {
                *slot = true;
            }
        }
    }

    let mut tracked_cursors = program.transfer_filter_cursors_for_scope(scope_id);

    // Emit required stages in strict topological order (0..num_stages).
    for (s_idx, stage) in transfer.stages.iter().enumerate() {
        if !needed_stage.get(s_idx).copied().unwrap_or(false) {
            continue;
        }
        let Some(source) = table_references.joined_tables().get(stage.source_idx) else {
            continue;
        };
        let Some(btree) = source.btree() else {
            continue;
        };

        // At outermost loop, build every unbuilt output of this stage in one pass so sibling
        // targets never rescan `source`; inside nested loops, build only locally needed outputs.
        let output_fids: Vec<usize> = stage
            .output_filter_ids
            .iter()
            .copied()
            .filter(|&fid| {
                filter_cursors.get(fid).copied().flatten().is_none()
                    && (at_outermost_loop || needed_filter.get(fid).copied().unwrap_or(false))
            })
            .collect();
        if output_fids.is_empty() {
            continue;
        }

        // Gather upstream cascade probes for this stage.
        let mut incoming_probes: Vec<StarProbe> =
            Vec::with_capacity(stage.incoming_filter_ids.len());
        let mut check_empty: Vec<CursorID> = Vec::with_capacity(stage.incoming_filter_ids.len());
        for &in_fid in &stage.incoming_filter_ids {
            let (Some(in_cursor), Some(in_filter)) = (
                filter_cursors.get(in_fid).copied().flatten(),
                transfer.filters.get(in_fid),
            ) else {
                continue;
            };
            check_empty.push(in_cursor);
            incoming_probes.push(StarProbe {
                cursor_id: in_cursor,
                keys: in_filter.keys.clone(),
                affinities: key_affinities(&in_filter.keys, table_references, predicates),
            });
        }

        let scan_cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(btree.clone()));
        let mut init_outputs: Vec<FilterInitOutput> = Vec::with_capacity(output_fids.len());
        let mut seal_cursors: Vec<CursorID> = Vec::with_capacity(output_fids.len());
        let mut stage_outputs: Vec<(usize, CursorID, String)> =
            Vec::with_capacity(output_fids.len());

        for (out_idx, &fid) in output_fids.iter().enumerate() {
            let Some(filter) = transfer.filters.get(fid) else {
                continue;
            };
            let out_cursor_id = if out_idx == 0 {
                scan_cursor_id
            } else {
                program.alloc_cursor_id(CursorType::BTreeTable(btree.clone()))
            };
            let sizing = FilterSizing {
                fp_per_key: filter.fp_per_key,
                max_bytes: filter.max_bytes,
            };
            init_outputs.push(FilterInitOutput {
                cursor_id: out_cursor_id,
                sizing,
            });
            seal_cursors.push(out_cursor_id);
            if !tracked_cursors.contains(&out_cursor_id) {
                tracked_cursors.push(out_cursor_id);
            }
            let aff = key_affinities(&filter.keys, table_references, predicates);
            stage_outputs.push((fid, out_cursor_id, aff));
        }

        let built = program.allocate_label();
        let loop_start = program.allocate_label();
        let skip = program.allocate_label();
        let loop_end = program.allocate_label();

        program.emit_insn(Insn::Once {
            target_pc_when_reentered: built,
        });
        program.emit_insn(Insn::FilterInit {
            data: Box::new(FilterInitData {
                outputs: init_outputs.into_boxed_slice(),
                check_empty: check_empty.into_boxed_slice(),
                pc_if_empty: built,
            }),
        });
        program.emit_insn(Insn::OpenRead {
            cursor_id: scan_cursor_id,
            root_page: btree.root_page,
            db: source.database_id,
        });
        program.emit_insn(Insn::Rewind {
            cursor_id: scan_cursor_id,
            pc_if_empty: loop_end,
        });
        program.set_table_cursor_override(source.internal_id, scan_cursor_id);
        program.preassign_label_to_next_insn(loop_start);

        for &term in &stage.local_terms {
            if let Some(cond) = predicates.get(term) {
                super::conditions::emit_where_term(
                    program,
                    table_references,
                    cond,
                    skip,
                    &t_ctx.resolver,
                )?;
            }
        }
        emit_probes(
            program,
            t_ctx,
            table_references,
            predicates,
            &incoming_probes,
            skip,
        )?;

        for &(fid, out_cursor_id, ref affinities) in &stage_outputs {
            let Some(filter) = transfer.filters.get(fid) else {
                continue;
            };
            let num_keys = filter.keys.len();
            let key_reg = program.alloc_registers(num_keys);
            for (idx, key) in filter.keys.iter().enumerate() {
                translate_expr(
                    program,
                    Some(table_references),
                    key.get_build_expr(predicates),
                    key_reg.checked_add(idx).ok_or_else(|| {
                        crate::LimboError::InternalError(
                            "predicate transfer: key register past usize".into(),
                        )
                    })?,
                    &t_ctx.resolver,
                )?;
            }
            if let Some(count) = std::num::NonZeroUsize::new(num_keys) {
                program.emit_insn(Insn::Affinity {
                    start_reg: key_reg,
                    count,
                    affinities: affinities.clone(),
                });
            }
            program.emit_insn(Insn::FilterAdd {
                cursor_id: out_cursor_id,
                key_reg,
                num_keys,
                sizing: Some(FilterSizing {
                    fp_per_key: filter.fp_per_key,
                    max_bytes: filter.max_bytes,
                }),
            });
        }

        program.preassign_label_to_next_insn(skip);
        program.emit_insn(Insn::Next {
            cursor_id: scan_cursor_id,
            pc_if_next: loop_start,
            fullscan: false,
            is_index: false,
        });
        program.preassign_label_to_next_insn(loop_end);
        program.clear_table_cursor_override(source.internal_id);
        program.emit_insn(Insn::FilterSeal {
            data: Box::new(FilterSealData {
                seal_cursors: seal_cursors.into_boxed_slice(),
                tracked_cursors: tracked_cursors.clone().into_boxed_slice(),
            }),
        });
        program.preassign_label_to_next_insn(built);

        for (fid, out_cursor_id, _) in stage_outputs {
            if let Some(slot) = filter_cursors.get_mut(fid) {
                *slot = Some(out_cursor_id);
            }
            if at_outermost_loop {
                program.record_transfer_filter_cursor(scope_id, fid, out_cursor_id);
            }
        }
    }

    let mut probes = Vec::with_capacity(target_filter_ids.len());
    for &fid in target_filter_ids {
        let (Some(cursor_id), Some(filter)) = (
            filter_cursors.get(fid).copied().flatten(),
            transfer.filters.get(fid),
        ) else {
            continue;
        };
        probes.push(StarProbe {
            cursor_id,
            keys: filter.keys.clone(),
            affinities: key_affinities(&filter.keys, table_references, predicates),
        });
    }
    Ok(probes)
}

/// Check the current row's keys against each cascade filter, in the planner's order or the run's
/// measured one (`Connection::set_star_filter_order`, T-QT.5.11): one `StarProbes`; a miss goes
/// to `skip`.
pub(super) fn emit_probes(
    program: &mut ProgramBuilder,
    t_ctx: &TranslateCtx,
    table_references: &TableReferences,
    predicates: &[WhereTerm],
    probes: &[StarProbe],
    skip: BranchOffset,
) -> Result<()> {
    if probes.is_empty() {
        return Ok(());
    }
    let mut keys = Vec::with_capacity(probes.len());
    for probe in probes {
        let num_keys = probe.keys.len();
        let key_reg = program.alloc_registers(num_keys);
        for (idx, key) in probe.keys.iter().enumerate() {
            translate_expr(
                program,
                Some(table_references),
                key.get_probe_expr(predicates),
                key_reg.checked_add(idx).ok_or_else(|| {
                    crate::LimboError::InternalError(
                        "predicate transfer: key register past usize".into(),
                    )
                })?,
                &t_ctx.resolver,
            )?;
        }
        if let Some(count) = std::num::NonZeroUsize::new(num_keys) {
            program.emit_insn(Insn::Affinity {
                start_reg: key_reg,
                count,
                affinities: probe.affinities.clone(),
            });
        }
        keys.push(crate::vdbe::insn::StarProbeKeys {
            cursor_id: probe.cursor_id,
            key_reg,
            num_keys,
        });
    }
    program.emit_insn(Insn::StarProbes {
        data: Box::new(crate::vdbe::insn::StarProbesData {
            probes: keys.into_boxed_slice(),
            target_pc: skip,
            order: t_ctx.resolver.star_filter_order(),
        }),
    });
    Ok(())
}
