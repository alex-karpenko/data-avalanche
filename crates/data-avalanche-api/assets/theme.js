// The console's theme (Admin_Console §10), set before the page draws: every page loads this in
// its head. Light or Dark, chosen in the user menu, is kept in this browser's local storage under
// `data-avalanche.theme` and marks the page `data-theme`; Auto (nothing kept) leaves the page to
// follow the system. Storage the browser refuses reads as Auto.
(function () {
  try {
    var theme = localStorage.getItem('data-avalanche.theme');
    if (theme === 'light' || theme === 'dark') document.documentElement.setAttribute('data-theme', theme);
  } catch (e) {
    // Auto.
  }
})();
