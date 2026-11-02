package benchmark

import (
	"encoding/csv"
	"fmt"
	"html"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

func report(dir string, r Result) error {
	f, err := os.Create(filepath.Join(dir, "samples.csv"))
	if err != nil {
		return err
	}
	w := csv.NewWriter(f)
	if err = w.Write([]string{"seconds", "scope", "node", "vnode", "offered", "ack", "rejected", "unavailable", "unexpected", "queue", "offered_rps", "ack_rps", "latency_p95_ms", "generator_lag_p95_ms", "queue_p95_ms", "rows", "data_bytes", "capacity", "staging", "reserved", "active_view", "installed_grants", "pending_transfers", "network_calls", "observer_ms", "view_variants", "writer_view_variants", "writer_direct", "writer_forwarded", "writer_refreshes", "row_cv", "max_row_share", "summary_rows", "summary_owner_conflicts", "summary_contributes", "summary_gets", "inventory_calls", "cross_machine_calls", "update_ms", "update_errors", "update_ticks", "zones_transferred", "zones_total", "phase", "machines"}); err != nil {
		f.Close()
		return err
	}
	for _, s := range r.Samples {
		values := []any{s.Seconds, s.Scope, s.Node, s.VNode, s.Scheduled, s.ACK, s.Rejected, s.Transient, s.Unexpected, s.Queue, s.OfferedRPS, s.ACKRPS, s.P95MS, s.ScheduleLagP95MS, s.QueueP95MS, s.Rows, s.Bytes, s.Capacity, s.Staging, s.Reserved, s.Active, s.Grants, s.PendingTransfers, s.Calls, s.ObserverMS, s.ViewVariants, s.WriterViewVariants, s.WriterDirect, s.WriterForwarded, s.WriterRefreshes, s.RowCV, s.MaxRowShare, s.SummaryRows, s.SummaryOwnerConflicts, s.SummaryContributes, s.SummaryGets, s.InventoryCalls, s.Cross, s.UpdateMS, s.UpdateErrors, s.UpdateTicks, s.ZonesTransferred, s.ZonesTotal, s.Phase, s.Machines}
		row := make([]string, len(values))
		for i, v := range values {
			row[i] = fmt.Sprint(v)
		}
		if err = w.Write(row); err != nil {
			f.Close()
			return err
		}
	}
	w.Flush()
	err = w.Error()
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	var b strings.Builder
	b.WriteString(`<!doctype html><meta charset="utf-8"><title>Indexus benchmark</title><style>body{font:15px system-ui;max-width:1200px;margin:30px auto;padding:20px;background:#f5f7fb;color:#17263a}section{background:white;padding:18px;margin:16px 0;border-radius:10px}svg{width:100%;height:auto}code{word-break:break-all}table{border-collapse:collapse}td,th{padding:8px;border-bottom:1px solid #ccd}h2{font-size:19px}</style>`)
	fmt.Fprintf(&b, "<h1>%s · %d opérations · %s</h1><p>Dataset <code>%s</code> · seed %d · %s</p>", html.EscapeString(r.Config.Profile), r.Config.Items, html.EscapeString(r.Classification), r.DatasetSHA256, r.Config.Seed, html.EscapeString(r.GoVersion))
	fmt.Fprintf(&b, "<p>ACK %d / %d · refus %d · indisponibles %d · inattendus %d · charge %.2fs · %.1f ACK/s · p95 %.1f ms depuis l’heure prévue, %.1f ms de service · stockage %s · total avec récupération et audit %.2fs</p>", r.ACK, r.Scheduled, r.Rejected, r.Transient, r.Unexpected, r.LoadSeconds, r.ACKPerSecond, r.LatencyP95MS, r.ServiceP95MS, html.EscapeString(r.Config.StorageMode), r.DurationSeconds)
	fmt.Fprintf(&b, "<p>Cœur causal sur bases Bolt locales, transport en mémoire. Le mode de stockage ci-dessus précise si les commits sont physiquement synchronisés. Un processus simulé = un vnode ; toutes les instances partagent le CPU et le disque hôte. Chaque machine simulée peut limiter ses requêtes concurrentes (%d slots, 0 = illimité) et imposer %.1f ms de service minimal. Ce n’est pas une mesure HTTP ni une capacité multi-machine physique. Les compteurs de lignes pendant transfert sont indicatifs ; l’audit final vérifie les ACK et les doublons.</p>", r.Config.MachineSlots, r.Config.MachineServiceMS)
	meshRows := filterSamples(r.Samples, "mesh", "")
	if r.Config.Summaries {
		converged := "non convergé dans le budget de drain"
		if r.SummaryConvergedSeconds >= 0 {
			converged = fmt.Sprintf("racine convergée %.2fs après la dernière écriture", r.SummaryConvergedSeconds)
		}
		fmt.Fprintf(&b, "<section><h2>Compteurs dérivés</h2><p>Chemin complet <code>indexus.Node</code> : fold same-vnode après commit, push versionné vers les parents distants, poll de réparation toutes les %.1fs. %d machines simulées, %.1f ms de latence injectée par saut inter-machine (clients inclus). %s. %d préfixes vérifiés contre les enregistrements autoritaires, %d écarts. RPC : %d contributions, %d lectures de résumés, %d inventaires, %d appels inter-machines. Update : %d ticks, %d erreurs.</p></section>", r.Config.UpdateSeconds, max(r.Config.Machines, 1), r.Config.LatencyMS, converged, r.SummaryChecked, r.SummaryMismatches, r.SummaryContributes, r.SummaryGets, r.InventoryCalls, r.CrossMachineCalls, r.UpdateTicks, r.UpdateErrors)
		chart(&b, "Fraîcheur — lignes acquittées / lignes vues par les racines @ (Σ collections)", meshRows, func(s Sample) float64 { return float64(s.ACK) }, func(s Sample) float64 { return float64(s.SummaryRows) })
		chart(&b, "Retard de la racine (lignes acquittées non encore comptées)", meshRows, func(s Sample) float64 { return math.Max(0, float64(s.ACK-s.SummaryRows)) }, nil)
		chart(&b, "RPC résumés cumulés — contributions / lectures", meshRows, func(s Sample) float64 { return float64(s.SummaryContributes) }, func(s Sample) float64 { return float64(s.SummaryGets) })
		chart(&b, "RPC cumulés — inventaires / appels inter-machines", meshRows, func(s Sample) float64 { return float64(s.InventoryCalls) }, func(s Sample) float64 { return float64(s.Cross) })
		chart(&b, "Coût du job Update (ms, tick le plus lent par intervalle)", meshRows, func(s Sample) float64 { return s.UpdateMS }, nil)
	}
	chart(&b, "Débit observé — arrivées / ACK (op/s)", meshRows, func(s Sample) float64 { return s.OfferedRPS }, func(s Sample) float64 { return s.ACKRPS })
	chart(&b, "Latence p95 depuis l’heure prévue / retard générateur (ms, par intervalle)", meshRows, func(s Sample) float64 { return s.P95MS }, func(s Sample) float64 { return s.ScheduleLagP95MS })
	chart(&b, "Refus cumulés / indisponibilités cumulées", meshRows, func(s Sample) float64 { return float64(s.Rejected) }, func(s Sample) float64 { return float64(s.Transient) })
	chart(&b, "Files — attente / transferts non terminés", meshRows, func(s Sample) float64 { return float64(s.Queue) }, func(s Sample) float64 { return float64(s.PendingTransfers) })
	chart(&b, "Charge encodée / staging (octets, hors pages et preuves)", meshRows, func(s Sample) float64 { return float64(s.Bytes) }, func(s Sample) float64 { return float64(s.Staging) })
	chart(&b, "Convergence — vues distinctes / taille de la plus grande vue", meshRows, func(s Sample) float64 { return float64(s.ViewVariants) }, func(s Sample) float64 { return float64(s.Active) })
	chart(&b, "Routage writers — direct / relayé (cumul)", meshRows, func(s Sample) float64 { return float64(s.WriterDirect) }, func(s Sample) float64 { return float64(s.WriterForwarded) })
	chart(&b, "Writers — vues distinctes / rafraîchissements (cumul)", meshRows, func(s Sample) float64 { return float64(s.WriterViewVariants) }, func(s Sample) float64 { return float64(s.WriterRefreshes) })
	chart(&b, "Déséquilibre des lignes — coefficient de variation / part du nœud maximal", meshRows, func(s Sample) float64 { return s.RowCV }, func(s Sample) float64 { return s.MaxRowShare })
	chart(&b, "Coût de l’observation (ms)", meshRows, func(s Sample) float64 { return s.ObserverMS }, nil)
	fmt.Fprintf(&b, "<p>Refus : file du générateur %d, capacité de données %d ; retries de join %d. Writers : %d, routages directs %d, relayés %d, rafraîchissements %d. Équilibre final : CV %.1f%%, part maximale %.1f%%. Appels transport : %d (%.2f/ACK). Environnement : %s. Paliers demandés : %v op/s.</p>", r.QueueRejected, r.CapacityRejected, r.ControlRetries, r.Config.Writers, r.WriterDirect, r.WriterForwarded, r.WriterRefreshes, 100*r.RowCV, 100*r.MaxRowShare, r.NetworkCalls, float64(r.NetworkCalls)/max(float64(r.ACK), 1), html.EscapeString(r.Platform), r.Config.Rates)
	if r.Config.ScaleSeconds > 0 {
		machineLimit := "sans plafond explicite"
		if r.Config.MaxMachines > 0 {
			machineLimit = fmt.Sprintf("%d machines au plus", r.Config.MaxMachines)
		}
		fmt.Fprintf(&b, "<section><h2>Scaling</h2><p>Limite %d lignes par vnode, %d vnodes par machine au plus, %s. Fin de run : %d vnodes sur %d machines.</p>", r.Config.ItemsPerVNode, r.Config.MaxVNodesPerMachine, machineLimit, r.FinalVNodes, r.FinalMachines)
		if len(r.Spawns) > 0 {
			b.WriteString("<table><tr><th>t (s)</th><th>Donneur</th><th>Lignes</th><th>Zones / bits exam. / non vides / équilibrés</th><th>Fork ≥ garde</th><th>Donne / garde (plan)</th><th>Donneur allégé de</th><th>Volé aux autres</th><th>Machine</th><th>Nouveau vnode</th><th>Activation (s)</th><th>Couverture (s)</th><th>Issue</th></tr>")
			for _, e := range r.Spawns {
				issue := "ok"
				switch {
				case e.NoCapacity:
					issue = "aucune machine disponible"
				case e.Error != "":
					issue = e.Error
				case e.AcquireError != "":
					issue = "acquisition échouée : " + e.AcquireError
				case !e.Acquired:
					issue = "acquisition inachevée"
				}
				machine := fmt.Sprint(e.Machine)
				if e.NewMachine {
					machine += " (nouvelle)"
				}
				fmt.Fprintf(&b, "<tr><td>%.1f</td><td><code>%s</code></td><td>%d</td><td>%d / %d / %d / %d</td><td>%d ≥ %d</td><td>%d / %d</td><td>%d</td><td>%d</td><td>%s</td><td><code>%s</code></td><td>%.2f</td><td>%.2f</td><td>%s</td></tr>", e.Seconds, html.EscapeString(e.Donor), e.DonorRows, e.OwnedZones, e.ExaminedBits, e.NonEmptyBits, e.BalancedBits, e.ForkBit, e.GuardBit, e.DonateRows, e.KeepRows, e.DonorLostRows, e.StolenRows, machine, html.EscapeString(e.Name), e.JoinSeconds, e.CoverageSeconds, html.EscapeString(issue))
			}
			b.WriteString("</table>")
		}
		b.WriteString("</section>")
	}
	b.WriteString("<h2>Nœuds et vnodes</h2><p>Bleu : première série ; orange : seconde. Axe horizontal : secondes ; valeurs normalisées sur le maximum indiqué. Les points conservent leur horodatage réel.</p>")
	nodes := map[string]bool{}
	for _, s := range r.Samples {
		if s.Scope != "node" || nodes[s.Node] {
			continue
		}
		nodes[s.Node] = true
		samples := filterSamples(r.Samples, "node", s.Node)
		chart(&b, s.Node+" / "+s.VNode+" — lignes autoritaires observées", samples, func(s Sample) float64 { return float64(s.Rows) }, nil)
		chart(&b, s.Node+" — charge encodée / capacité", samples, func(s Sample) float64 { return float64(s.Bytes) }, func(s Sample) float64 { return float64(s.Capacity) })
		if len(samples) > 0 {
			last := samples[len(samples)-1]
			fmt.Fprintf(&b, "<p>%s : %d lignes, %d/%d octets, %d grants installés historiques, vue %d vnodes, %d transferts en attente.</p>", html.EscapeString(s.Node), last.Rows, last.Bytes, last.Capacity, last.Grants, last.Active, last.PendingTransfers)
		}
	}
	b.WriteString("<section><h2>Diagnostic</h2>")
	for _, e := range append(append([]string{}, r.AuditErrors...), r.OperationalErrors...) {
		fmt.Fprintf(&b, "<p>%s</p>", html.EscapeString(e))
	}
	b.WriteString("<p>Une baisse de débit ne prouve pas à elle seule l’absence de bug. Une violation de conservation ou de capacité reste un bug même si le replay réussit. Une indisponibilité sans inventaire complet reste indéterminée. La capacité disque et les zones atomiques peuvent saturer même à faible vitesse.</p></section>")
	return os.WriteFile(filepath.Join(dir, "report.html"), []byte(b.String()), 0600)
}
func filterSamples(all []Sample, scope, node string) []Sample {
	var out []Sample
	for _, s := range all {
		if s.Scope == scope && (node == "" || s.Node == node) {
			out = append(out, s)
		}
	}
	return out
}
func chart(b *strings.Builder, title string, rows []Sample, a, c func(Sample) float64) {
	if len(rows) == 0 {
		return
	}
	xmax, ymax := rows[len(rows)-1].Seconds, 1.0
	for _, s := range rows {
		ymax = max(ymax, a(s))
		if c != nil {
			ymax = max(ymax, c(s))
		}
	}
	fmt.Fprintf(b, "<section><h2>%s</h2><svg viewBox='0 0 900 220' role='img' aria-label='%s'><path d='M50 15V185H880' fill='none' stroke='#899'/><text x='4' y='20' font-size='12'>%.1f</text><text x='50' y='210' font-size='12'>0 s</text><text x='800' y='210' font-size='12'>%.2f s</text>", html.EscapeString(title), html.EscapeString(title), ymax, xmax)
	for i, fn := range []func(Sample) float64{a, c} {
		if fn == nil {
			continue
		}
		color := []string{"#1674c9", "#d47715"}[i]
		fmt.Fprintf(b, "<polyline fill='none' stroke='%s' stroke-width='2' points='", color)
		for _, s := range rows {
			fmt.Fprintf(b, "%s,%s ", strconv.FormatFloat(50+830*s.Seconds/max(xmax, 1e-9), 'f', 2, 64), strconv.FormatFloat(185-165*fn(s)/ymax, 'f', 2, 64))
		}
		b.WriteString("'/>")
	}
	b.WriteString("</svg></section>")
}
