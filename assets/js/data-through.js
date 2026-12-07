// Fills every .data-through element with "Data updated through games played on <date>", from
// reports/data_through.json (written by the daily run). Hides the elements if the file can't be read.
(function () {
	var MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August",
		"September", "October", "November", "December"];
	function fill(text) {
		document.querySelectorAll(".data-through").forEach(function (el) {
			if (text) { el.textContent = text; el.style.display = ""; } else { el.style.display = "none"; }
		});
	}
	fetch("reports/data_through.json", { cache: "no-cache" })
		.then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); })
		.then(function (d) {
			var p = String(d.last_game_date).split("-").map(Number);
			fill("Data updated through games played on " + MONTHS[p[1] - 1] + " " + p[2] + ", " + p[0]);
		})
		.catch(function () { fill(null); });
})();
