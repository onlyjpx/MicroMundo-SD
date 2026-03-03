export default function Mapa({ magos, selecionar }) {
    return (
        <div
            className="relative bg-gray-900 border border-gray-700"
            style={{ width: 600, height: 600 }}
        >
            {Object.entries(magos).map(([nome, pos]) => (
                <div
                    key={nome}
                    onClick={() => selecionar(nome)}
                    className="absolute w-5 h-5 bg-cyan-400 rounded-full cursor-pointer"
                    style={{
                        left: pos.x * 20,
                        top: pos.y * 20,
                    }}
                >
          <span className="absolute -top-4 left-0 text-xs text-white">
            {nome}
          </span>
                </div>
            ))}
        </div>
    );
}
