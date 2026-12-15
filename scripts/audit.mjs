import ts from "typescript";
import fs from "node:fs";
import path from "node:path";

const root = process.cwd();
const sourceRoots = ["src", "tests", "edge-proxy/src"];
const files = sourceRoots.flatMap(dir => walk(path.join(root, dir))).filter(file => file.endsWith(".ts"));
const rel = file => path.relative(root, file).split(path.sep).join("/");
const sourceFiles = files.filter(file => file.includes(path.sep + "src" + path.sep));
const graph = new Map(files.map(file => [file, new Set()]));
const externalImports = new Set();
const exportNames = new Map();
const diagnostics = [];

function walk(dir) {
  if (!fs.existsSync(dir)) return [];
  return fs.readdirSync(dir, { withFileTypes: true }).flatMap(entry => {
    const full = path.join(dir, entry.name);
    return entry.isDirectory() ? walk(full) : [full];
  });
}
function resolveLocal(from, specifier) {
  const base = path.resolve(path.dirname(from), specifier);
  for (const candidate of [base, base + ".ts", path.join(base, "index.ts")]) {
    if (fs.existsSync(candidate) && fs.statSync(candidate).isFile()) return candidate;
  }
  return null;
}
for (const file of files) {
  const ast = ts.createSourceFile(file, fs.readFileSync(file, "utf8"), ts.ScriptTarget.Latest, true);
  const exports = [];
  function visit(node) {
    if ((ts.isImportDeclaration(node) || ts.isExportDeclaration(node)) &&
        node.moduleSpecifier && ts.isStringLiteral(node.moduleSpecifier)) {
      const spec = node.moduleSpecifier.text;
      if (spec.startsWith(".")) {
        const target = resolveLocal(file, spec);
        if (!target) diagnostics.push("unresolved import: " + rel(file) + " -> " + spec);
        else graph.get(file)?.add(target);
      } else {
        externalImports.add(spec.split("/")[0].startsWith("@") ? spec.split("/").slice(0, 2).join("/") : spec.split("/")[0]);
      }
    }
    if (ts.isVariableStatement(node) && node.modifiers?.some(m => m.kind === ts.SyntaxKind.ExportKeyword)) {
      for (const declaration of node.declarationList.declarations)
        if (ts.isIdentifier(declaration.name)) exports.push(declaration.name.text);
    } else if ((ts.isFunctionDeclaration(node) || ts.isClassDeclaration(node) ||
        ts.isInterfaceDeclaration(node) || ts.isTypeAliasDeclaration(node) || ts.isEnumDeclaration(node)) &&
        node.modifiers?.some(m => m.kind === ts.SyntaxKind.ExportKeyword) && node.name) {
      exports.push(node.name.text);
    }
    ts.forEachChild(node, visit);
  }
  visit(ast);
  exportNames.set(file, exports);
}
const entrypoints = [
  path.join(root, "src/entrypoints/server.ts"),
  path.join(root, "src/http/app.ts"),
  path.join(root, "src/index.ts"),
  path.join(root, "edge-proxy/src/index.ts"),
  path.join(root, "tests/integration/optimizer.test.ts")
];
const reachable = new Set();
function mark(file) {
  if (reachable.has(file)) return;
  reachable.add(file);
  for (const next of graph.get(file) ?? []) mark(next);
}
for (const entry of entrypoints) if (fs.existsSync(entry)) mark(entry);
const unreachable = sourceFiles.filter(file => !reachable.has(file));
const visiting = new Set(), visited = new Set(), cycles = new Set();
function detectCycles(file, chain = []) {
  if (visiting.has(file)) {
    const start = chain.indexOf(file);
    cycles.add(chain.slice(start).concat(file).map(rel).join(" -> "));
    return;
  }
  if (visited.has(file)) return;
  visiting.add(file);
  for (const next of graph.get(file) ?? []) detectCycles(next, chain.concat(file));
  visiting.delete(file);
  visited.add(file);
}
for (const file of files) detectCycles(file);
const allText = files.map(file => fs.readFileSync(file, "utf8")).join("\n");
const unusedExports = [];
for (const [file, names] of exportNames) for (const name of names) {
  const count = allText.match(new RegExp("\\b" + name.replace(/[$]/g, "\\$") + "\\b", "g"))?.length ?? 0;
  if (count < 2) unusedExports.push(rel(file) + ":" + name);
}
const pkg = JSON.parse(fs.readFileSync(path.join(root, "package.json"), "utf8"));
const configText = [
  fs.readFileSync(path.join(root, "package.json"), "utf8"),
  fs.readFileSync(path.join(root, "tsconfig.json"), "utf8"),
  fs.readFileSync(path.join(root, "wrangler.jsonc"), "utf8")
].join("\n");
const unusedDependencies = [];
for (const name of [...Object.keys(pkg.dependencies ?? {}), ...Object.keys(pkg.devDependencies ?? {})]) {
  if (!externalImports.has(name) && !configText.includes(name) && !configText.includes(name.split("/").at(-1)))
    unusedDependencies.push(name);
}
console.log("Static graph: " + files.length + " TypeScript files; " +
  [...graph.values()].reduce((n, edges) => n + edges.size, 0) + " local edges");
console.log("Unreachable source files: " + unreachable.length);
console.log("Circular imports: " + cycles.size);
console.log("Potential unused exports: " + unusedExports.length);
console.log("Potential unused dependencies: " + unusedDependencies.length);
for (const issue of diagnostics) console.error(issue);
for (const issue of unreachable) console.error("unreachable: " + rel(issue));
for (const issue of cycles) console.error("cycle: " + issue);
for (const issue of unusedExports) console.error("unused export: " + issue);
for (const issue of unusedDependencies) console.error("unused dependency: " + issue);
if (diagnostics.length || unreachable.length || cycles.size || unusedExports.length || unusedDependencies.length) process.exitCode = 1;
