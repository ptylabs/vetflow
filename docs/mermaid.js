// Draws the ```mermaid blocks of the documentation. mdBook leaves them as
// code, so this loads Mermaid and replaces each block with its drawing, in
// the dark or light style of the current theme.
(async () => {
  const blocks = document.querySelectorAll("code.language-mermaid");
  if (blocks.length === 0) {
    return;
  }
  const { default: mermaid } = await import(
    "https://cdn.jsdelivr.net/npm/mermaid@11/dist/mermaid.esm.min.mjs"
  );
  const classes = document.documentElement.classList;
  const dark = ["coal", "navy", "ayu"].some((theme) => classes.contains(theme));
  mermaid.initialize({ startOnLoad: false, theme: dark ? "dark" : "default" });
  for (const code of blocks) {
    const graph = document.createElement("pre");
    graph.className = "mermaid";
    graph.textContent = code.textContent;
    code.parentElement.replaceWith(graph);
  }
  await mermaid.run();
})();
