import { defineConfig } from 'tsup';

export default defineConfig({
  entry: {
    index: 'src/index.ts',
    'network/index': 'src/network/index.ts',
    'observability/index': 'src/observability/index.ts',
    'strace/index': 'src/components/strace/index.ts',
    'code-editor/index': 'src/components/code-editor/index.ts',
    'testing/index': 'src/testing/index.ts',
  },
  format: ['esm'],
  clean: true,
  dts: true,
  splitting: true,
  sourcemap: true,
  external: [
    'react',
    'react-dom',
    'next-themes',
    'sonner',
    '@tanstack/react-table',
    'monaco-editor',
    /^monaco-editor\//,
    '@monaco-editor/react',
  ],
});
