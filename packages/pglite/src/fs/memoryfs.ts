import { EmscriptenBuiltinFilesystem } from './base.js'
import { PGDATA } from '../initdb.js'
import type { PostgresMod } from '../postgresMod.js'

interface MemfsNode extends FS.FSNode {
  parent: MemfsNode
  name_next?: MemfsNode | null
  atime: number
  mtime: number
  ctime: number
  usedBytes?: number
  contents?: Uint8Array | Record<string, MemfsNode>
  link?: string
  stream_ops: FS.StreamOps
}

interface MemfsStreamShared {
  flags: number
  position: number
}

interface MemfsStream extends FS.FSStream {
  fd: number
  path: string
  seekable: boolean
  error: boolean
  node: MemfsNode
  shared: MemfsStreamShared
  stream_ops: FS.StreamOps
  ungotten: number[]
}

type RuntimeFs = PostgresMod['FS'] & {
  root: MemfsNode
  streams: Array<MemfsStream | null>
  hashAddNode: (node: MemfsNode) => void
  hashRemoveNode: (node: MemfsNode) => void
  createStream: (
    stream: Omit<
      MemfsStream,
      'fd' | 'flags' | 'position' | 'isRead' | 'isWrite' | 'isAppend' | 'object'
    >,
    fd: number,
  ) => MemfsStream
}

type CapturedNode =
  | {
      kind: 'dir'
      node: MemfsNode
      parent: MemfsNode
      name: string
      mode: number
      atime: number
      mtime: number
      ctime: number
      children: Array<[string, MemfsNode]>
    }
  | {
      kind: 'file'
      node: MemfsNode
      parent: MemfsNode
      name: string
      mode: number
      atime: number
      mtime: number
      ctime: number
      data: Uint8Array
    }
  | {
      kind: 'link'
      node: MemfsNode
      parent: MemfsNode
      name: string
      mode: number
      atime: number
      mtime: number
      ctime: number
      link: string
    }

interface CapturedRoot {
  node: MemfsNode
  /** Ancestor links from this root up to (but not including) FS.root, deepest-first. */
  ancestors: Array<{ parent: MemfsNode; name: string; node: MemfsNode }>
}

interface CapturedStream {
  fd: number
  node: MemfsNode
  path: string
  sharedIndex: number
  seekable: boolean
}

export interface MemoryFsSnapshot {
  roots: CapturedRoot[]
  nodes: Map<MemfsNode, CapturedNode>
  sharedStates: MemfsStreamShared[]
  memfsStreams: CapturedStream[]
  preservedStreams: Map<number, MemfsStream>
}

const EMPTY_BYTES = new Uint8Array(0)

function unhashNode(fs: RuntimeFs, node: MemfsNode): void {
  fs.hashRemoveNode(node)
  node.name_next = null
}

function unhashSubtree(
  fs: RuntimeFs,
  node: MemfsNode,
  includeSelf: boolean,
): void {
  if (includeSelf) {
    unhashNode(fs, node)
  }
  if (fs.isDir(node.mode) && node.contents) {
    const children = node.contents as Record<string, MemfsNode>
    for (const name of Object.keys(children)) {
      unhashSubtree(fs, children[name], true)
    }
  }
}

function recordAncestors(start: MemfsNode) {
  const ancestors: Array<{ parent: MemfsNode; name: string; node: MemfsNode }> =
    []
  let cur = start
  while (cur.parent && cur.parent !== cur) {
    ancestors.push({ parent: cur.parent, name: cur.name, node: cur })
    cur = cur.parent
  }
  return ancestors
}

function captureNodeGraph(
  fs: RuntimeFs,
  memfs: Emscripten.FileSystemType,
  node: MemfsNode,
  nodes: Map<MemfsNode, CapturedNode>,
): void {
  if (nodes.has(node)) return
  if (node.mount.type !== memfs) {
    throw new Error(
      `In-memory snapshot cannot capture non-MEMFS node "${node.name}".`,
    )
  }
  const base = {
    node,
    parent: node.parent,
    name: node.name,
    mode: node.mode,
    atime: node.atime,
    mtime: node.mtime,
    ctime: node.ctime,
  }
  if (fs.isDir(node.mode)) {
    const contents =
      (node.contents as Record<string, MemfsNode> | undefined) ?? {}
    const children = Object.entries(contents)
    nodes.set(node, { ...base, kind: 'dir', children })
    for (const [, child] of children) {
      captureNodeGraph(fs, memfs, child, nodes)
    }
  } else if (fs.isFile(node.mode)) {
    const used = node.usedBytes ?? 0
    const contents = node.contents as Uint8Array | undefined
    const data = contents && used > 0 ? contents.slice(0, used) : EMPTY_BYTES
    nodes.set(node, { ...base, kind: 'file', data })
  } else if (fs.isLink(node.mode)) {
    nodes.set(node, { ...base, kind: 'link', link: node.link ?? '' })
  }
}

function restoreFileData(node: MemfsNode, data: Uint8Array): void {
  const len = data.byteLength
  const cur = node.contents as Uint8Array | undefined
  const canReuse =
    cur !== undefined &&
    len > 0 &&
    cur.byteLength >= len &&
    cur.byteLength <= Math.max(len * 2, 65536)
  if (canReuse) {
    cur.set(data)
    // Zero reusable tail so later sparse writes cannot expose discarded bytes.
    if (cur.byteLength > len) {
      cur.fill(0, len)
    }
  } else {
    node.contents = len > 0 ? data.slice() : new Uint8Array(0)
  }
  node.usedBytes = len
}

function restoreNodeInPlace(entry: CapturedNode): void {
  const n = entry.node
  n.parent = entry.parent
  n.name = entry.name
  n.mode = entry.mode
  n.atime = entry.atime
  n.mtime = entry.mtime
  n.ctime = entry.ctime
  if (entry.kind === 'dir') {
    const contents: Record<string, MemfsNode> = {}
    for (const [name, child] of entry.children) {
      contents[name] = child
    }
    n.contents = contents
  } else if (entry.kind === 'file') {
    restoreFileData(n, entry.data)
  } else {
    n.link = entry.link
  }
}

export class MemoryFS extends EmscriptenBuiltinFilesystem {
  captureSnapshot(): MemoryFsSnapshot {
    const mod = this.pg!.Module
    const fs = mod.FS as unknown as RuntimeFs
    const memfs = mod.MEMFS
    const nodes = new Map<MemfsNode, CapturedNode>()
    const roots: CapturedRoot[] = []
    const rootNodes = new Set<MemfsNode>()

    const addRoot = (node: MemfsNode): void => {
      if (rootNodes.has(node)) return
      rootNodes.add(node)
      roots.push({ node, ancestors: recordAncestors(node) })
      captureNodeGraph(fs, memfs, node, nodes)
    }

    const pgdataNode = fs.lookupPath(PGDATA, { follow: false })
      .node as MemfsNode
    addRoot(pgdataNode)
    for (const target of this.#collectTablespaceRoots(fs, pgdataNode)) {
      addRoot(target)
    }

    const streams = this.#captureStreams(fs, memfs, nodes)
    return { roots, nodes, ...streams }
  }

  restoreSnapshot(snapshot: MemoryFsSnapshot): void {
    const fs = this.pg!.Module.FS as unknown as RuntimeFs
    this.#unhashBeforeRestore(fs, snapshot)
    for (const entry of snapshot.nodes.values()) {
      restoreNodeInPlace(entry)
    }
    this.#relinkAndHash(fs, snapshot)
    this.#restoreStreams(fs, snapshot)
  }

  #collectTablespaceRoots(fs: RuntimeFs, pgdataNode: MemfsNode): MemfsNode[] {
    const targets: MemfsNode[] = []
    const tblspcDir = (
      pgdataNode.contents as Record<string, MemfsNode> | undefined
    )?.pg_tblspc
    if (!tblspcDir || !fs.isDir(tblspcDir.mode) || !tblspcDir.contents) {
      return targets
    }
    for (const entry of Object.values(
      tblspcDir.contents as Record<string, MemfsNode>,
    )) {
      if (!fs.isLink(entry.mode) || !entry.link) continue
      try {
        targets.push(
          fs.lookupPath(entry.link, { follow: true }).node as MemfsNode,
        )
      } catch {
        throw new Error(
          `Cannot snapshot tablespace "${entry.name}" pointing to missing path "${entry.link}".`,
        )
      }
    }
    return targets
  }

  #captureStreams(
    fs: RuntimeFs,
    memfs: Emscripten.FileSystemType,
    nodes: Map<MemfsNode, CapturedNode>,
  ) {
    const sharedIndexByRef = new Map<MemfsStreamShared, number>()
    const sharedStates: MemfsStreamShared[] = []
    const memfsStreams: CapturedStream[] = []
    const preservedStreams = new Map<number, MemfsStream>()

    for (const stream of fs.streams) {
      if (!stream?.node) continue
      if (!fs.isFile(stream.node.mode) && !fs.isDir(stream.node.mode)) {
        preservedStreams.set(stream.fd, stream)
        continue
      }
      if (stream.node.mount.type !== memfs) {
        throw new Error(
          `Cannot snapshot open descriptor ${stream.fd} ("${stream.path}") on a non-MEMFS mount.`,
        )
      }
      captureNodeGraph(fs, memfs, stream.node, nodes)

      let sharedIndex = sharedIndexByRef.get(stream.shared)
      if (sharedIndex === undefined) {
        sharedIndex = sharedStates.length
        sharedIndexByRef.set(stream.shared, sharedIndex)
        sharedStates.push({
          flags: stream.shared.flags,
          position: stream.shared.position,
        })
      }
      memfsStreams.push({
        fd: stream.fd,
        node: stream.node,
        path: stream.path,
        sharedIndex,
        seekable: stream.seekable,
      })
    }
    return { sharedStates, memfsStreams, preservedStreams }
  }

  #unhashBeforeRestore(fs: RuntimeFs, snapshot: MemoryFsSnapshot): void {
    for (const root of snapshot.roots) {
      unhashSubtree(fs, root.node, false)
    }
    const rootSet = new Set(snapshot.roots.map((r) => r.node))
    for (const entry of snapshot.nodes.values()) {
      if (rootSet.has(entry.node)) continue
      const curParent = entry.node.parent
      if (
        curParent &&
        curParent !== entry.node &&
        !snapshot.nodes.has(curParent)
      ) {
        const parentContents = curParent.contents as
          | Record<string, MemfsNode>
          | undefined
        if (parentContents?.[entry.node.name] === entry.node) {
          delete parentContents[entry.node.name]
        }
      }
      unhashNode(fs, entry.node)
    }
  }

  #relinkAndHash(fs: RuntimeFs, snapshot: MemoryFsSnapshot): void {
    for (const root of snapshot.roots) {
      for (let i = root.ancestors.length - 1; i >= 0; i--) {
        const { parent, name, node } = root.ancestors[i]
        const parentContents = parent.contents as Record<string, MemfsNode>
        const existing = parentContents[name]
        if (existing && existing !== node) {
          unhashSubtree(fs, existing, true)
        }
        parentContents[name] = node
        node.parent = parent
        node.name = name
        unhashNode(fs, node)
        fs.hashAddNode(node)
      }
    }
    for (const entry of snapshot.nodes.values()) {
      if (entry.kind !== 'dir') continue
      for (const [, child] of entry.children) {
        unhashNode(fs, child)
        fs.hashAddNode(child)
      }
    }
  }

  #restoreStreams(fs: RuntimeFs, snapshot: MemoryFsSnapshot): void {
    for (const stream of [...fs.streams]) {
      if (!stream || snapshot.preservedStreams.get(stream.fd) === stream) {
        continue
      }
      try {
        fs.close(stream)
      } catch {
        // Ignore already-closed stream errors.
      }
    }

    const restoredShared = snapshot.sharedStates.map((s) => ({
      flags: s.flags,
      position: s.position,
    }))
    for (const saved of snapshot.memfsStreams) {
      fs.createStream(
        {
          node: saved.node,
          path: saved.path,
          shared: restoredShared[saved.sharedIndex],
          seekable: saved.seekable,
          stream_ops: saved.node.stream_ops,
          ungotten: [],
          error: false,
        },
        saved.fd,
      )
    }
  }

  async closeFs(): Promise<void> {
    this.pg!.Module.FS.quit()
  }
}
