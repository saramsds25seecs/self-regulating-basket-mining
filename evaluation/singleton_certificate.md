# Outsider bound from cumulative singleton supports

Let the last full refresh occur at time r. W_r is the multiset of receipt instances in the refreshed window, T is the retained buffer, and B0 bounds the support of each nonempty pattern X outside T in W_r. This includes patterns with support zero at r. Let H be the multiset of every admission after r through the current update, retaining admissions in H even after expiry. Write s_D(X) for the number of receipts in D containing every item of X.

Every current receipt either survived from W_r or came from H. Removing expired receipts can only decrease support. For each X outside T and every item i in X,

    s_current(X) <= s_Wr(X) + s_H(X) <= B0 + s_H({i}).

Hence B0 + M bounds every outsider, where M = max_i s_H({i}), or zero when H contains no items. This includes newly arriving items. M is at most the number of admitted receipts, since support counts receipt membership once. The singleton bound can therefore certify every state certified by the receipt bound **given the same last refresh and buffer**. Over a whole replay the two policies can refresh at different times.

If at least k tracked patterns have positive exact support, let theta be their kth-highest support. If B0 + M < theta, every pattern with support at least theta is tracked. Publishing all tracked patterns at or above theta gives the exact top k including ties. Equality requires a refresh because an outsider could tie. If fewer than k positive tracked patterns remain, the implementation refreshes. HTK provides exact support through rank L+1, including ties. Even if the buffer cuts a tie, the first excluded rank still supplies B0.

Each arrival bit in the existing delta masks denotes a distinct receipt. The tracker adds the population count of each mask to the corresponding cumulative singleton count and updates the maximum. Expiry subtracts tracked support only. A successful refresh resets all cumulative counts and installs its new bound. Duplicate batch IDs return before any state mutation. Only scalar singleton counts persist between batches. The added memory is proportional to the distinct items admitted since refresh.
