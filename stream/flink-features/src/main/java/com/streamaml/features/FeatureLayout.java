package com.streamaml.features;

/**
 * Where each value of a {@link Partial} lands in the 85-value feature vector (spec.yaml
 * {@code vector_order}). This is the contract between {@code AccountFeatureFunction} (fills a
 * partial) and {@code JoinHalvesFunction} (assembles the vector); a test pins it to
 * {@code feature_names_v1.txt}.
 *
 * <p>Vector: 9 tx features, 36 S-role account features (s_), 36 R-role account features (r_), then 4
 * relational features: s_new_counterparty_72h, r_new_counterparty_72h, r_returned_funds_24h,
 * s_amount_vs_out_avg_72h.
 *
 * <p>A partial holds the 38 values of ONE role: slots 0..35 the account block (the names after the
 * role prefix, in vector order), slots 36..37 the role's two relational features in the order of the
 * vector (OUT: s_new_counterparty_72h, s_amount_vs_out_avg_72h; IN: r_new_counterparty_72h,
 * r_returned_funds_24h). The 9 tx features are computed at the join from the transaction itself.
 */
public final class FeatureLayout {

    public static final int OUT = 0;
    public static final int IN = 1;

    public static final int TX_COUNT = 9;
    public static final int ACCOUNT_BLOCK = 36;
    public static final int RELATIONAL_PER_ROLE = 2;
    public static final int PARTIAL_SIZE = ACCOUNT_BLOCK + RELATIONAL_PER_ROLE;

    public static final int S_OFFSET = TX_COUNT;
    public static final int R_OFFSET = S_OFFSET + ACCOUNT_BLOCK;
    public static final int RELATIONAL_OFFSET = R_OFFSET + ACCOUNT_BLOCK;
    public static final int TOTAL = RELATIONAL_OFFSET + 4;

    // vector index of the relational slots
    private static final int S_NEW_COUNTERPARTY = RELATIONAL_OFFSET;
    private static final int R_NEW_COUNTERPARTY = RELATIONAL_OFFSET + 1;
    private static final int R_RETURNED_FUNDS = RELATIONAL_OFFSET + 2;
    private static final int S_AMOUNT_VS_OUT_AVG = RELATIONAL_OFFSET + 3;

    private FeatureLayout() {}

    /** Index in the 85-value vector of slot {@code slot} (0..37) of a partial of role {@code role}. */
    public static int vectorIndex(int role, int slot) {
        if (role != OUT && role != IN) {
            throw new IllegalArgumentException("role must be OUT (0) or IN (1), got " + role);
        }
        if (slot < 0 || slot >= PARTIAL_SIZE) {
            throw new IllegalArgumentException("slot out of range: " + slot);
        }
        if (slot < ACCOUNT_BLOCK) {
            return (role == OUT ? S_OFFSET : R_OFFSET) + slot;
        }
        int rel = slot - ACCOUNT_BLOCK;
        if (role == OUT) {
            return rel == 0 ? S_NEW_COUNTERPARTY : S_AMOUNT_VS_OUT_AVG;
        }
        return rel == 0 ? R_NEW_COUNTERPARTY : R_RETURNED_FUNDS;
    }

    /** The feature name at slot {@code slot} of a partial of role {@code role}. */
    public static String name(int role, int slot) {
        return FeatureNames.v1().get(vectorIndex(role, slot));
    }

    /** Slot of {@code name} for {@code role}, or -1 if that name is not in the role's partial. */
    public static int slotOf(int role, String name) {
        for (int slot = 0; slot < PARTIAL_SIZE; slot++) {
            if (name(role, slot).equals(name)) {
                return slot;
            }
        }
        return -1;
    }
}
