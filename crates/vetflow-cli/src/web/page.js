// Brings the page up to date every two seconds while it is looked at.
async function refresh() {
  if (!document.hidden) {
    const answer = await fetch(location.href);
    if (answer.ok) {
      const page = new DOMParser().parseFromString(await answer.text(), "text/html");
      const now = document.querySelector("main");
      const next = page.querySelector("main");
      // Replacing it would drop the text that someone has selected.
      if (now.innerHTML !== next.innerHTML) now.replaceWith(next);
    }
  }
}

function later() {
  setTimeout(() => refresh().catch(() => {}).finally(later), 2000);
}

later();
