// Marks player-seasons where much of the play-type data is estimated. NBA.com doesn't list some play
// types for some players (a traded player's stint with another team, or a row it dropped), so we
// estimate those plays from his box score and his team's totals. The "Estimated play-type share"
// column of the combined CSV is the share of his play-type plays estimated beyond NBA.com's 10-play
// listing line; the mark shows when that's above THRESHOLD %.
//   BucketsEst.load(rows)           after the CSV is parsed
//   BucketsEst.mark(player, year)   HTML to put after a player's name ('' if not marked)
//   BucketsEst.note()               HTML for the note under a table
(function () {
	var map = new Map();
	var COL = "Estimated play-type share";
	var LINK = "methodology.html#appendix-how-we-handle-gaps-in-data-sources";
	var THRESHOLD = 10;

	function key(player, year) { return String(player).trim() + "|" + String(year).trim(); }

	var css = document.createElement("style");
	css.textContent = ".est-mark{cursor:help;font-size:0.75em;margin-left:1px}" +
		".est-note{font-size:0.8em;margin:0.5em 0 1.5em 0;opacity:0.85}";
	document.head.appendChild(css);

	window.BucketsEst = {
		load: function (rows) {
			map.clear();
			rows.forEach(function (r) {
				var v = parseFloat(r[COL]);
				if (v > THRESHOLD && r.Player && r.Year) map.set(key(r.Player, r.Year), v);
			});
		},
		share: function (player, year) { return map.get(key(player, year)) || 0; },
		mark: function (player, year) {
			var v = map.get(key(player, year));
			if (!v) return "";
			return ' <sup class="est-mark" title="Partly estimated: ' + Math.round(v) + '% of this player\'s ' +
				'play-type plays. NBA.com didn\'t list some of his play types, so we estimate them from his ' +
				'box score and his team\'s totals.">&dagger;</sup>';
		},
		note: function () {
			return '<p class="est-note"><sup>&dagger;</sup> Over ' + THRESHOLD + '% of this player\'s play-type ' +
				'plays are estimated: NBA.com didn\'t list some of his play types (often a traded player\'s ' +
				'stint with another team), so we estimate them from his box score and his team\'s totals. ' +
				'Hover over the mark for how much. <a href="' + LINK + '">More</a></p>';
		},
		// Puts the note under the table and shows it only while a marked player is on screen
		watch: function (tableSel) {
			var $t = window.jQuery && jQuery(tableSel);
			if (!$t || !$t.length) return;
			var id = "est-note-" + $t.attr("id"), html = this.note();
			$t.on("draw.dt", function () {
				if (!document.getElementById(id)) {
					// after the scrolling container or DataTables' wrapper, so it sits below the paging
					var $wrap = $t.closest(".table-container");
					if (!$wrap.length) $wrap = $t.closest(".dt-container, .dataTables_wrapper");
					if (!$wrap.length) $wrap = $t;
					jQuery('<div id="' + id + '" style="display:none"></div>').html(html).insertAfter($wrap);
				}
				jQuery("#" + id).toggle($t.find(".est-mark").length > 0);
			});
		}
	};
})();
