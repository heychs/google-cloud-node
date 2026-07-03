const { execSync } = require('child_process');
const fs = require('fs');
const path = require('path');

const nativeDir = path.join(__dirname, '../native');
console.log(`Building native addon in: ${nativeDir}`);

try {
  // Build the Rust library in release mode
  execSync('cargo build --release', { cwd: nativeDir, stdio: 'inherit' });

  // Locate the dynamic library based on OS
  let libName;
  if (process.platform === 'darwin') {
    libName = 'libnative.dylib';
  } else if (process.platform === 'win32') {
    libName = 'native.dll';
  } else {
    libName = 'libnative.so'; // Linux/Unix
  }

  const srcPath = path.join(nativeDir, 'target/release', libName);
  const destPath = path.join(nativeDir, 'native.node');

  if (!fs.existsSync(srcPath)) {
    throw new Error(`Compiled library not found at ${srcPath}`);
  }

  console.log(`Copying compiled library: ${srcPath} -> ${destPath}`);
  fs.copyFileSync(srcPath, destPath);
  console.log('Native addon built successfully!');
} catch (err) {
  console.error('Failed to build native addon:', err);
  process.exit(1);
}
