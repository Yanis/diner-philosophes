package fr.master.philo.philosopher;

/**
 * Qui suis-je ? Identifiant, nombre de philosophes, adresse.
 * Sous Kubernetes (StatefulSet), les pods s'appellent philosopher-0, philosopher-1, …
 * et l'identifiant est lu dans le nom d'hôte.
 */
public record Identity(int id, int count, String selfUrl) {

    public static Identity from(PhilosopherProperties p) {
        int id = p.id();
        if (p.idFromHostname()) {
            String host = System.getenv().getOrDefault("HOSTNAME", "philosopher-0");
            id = Integer.parseInt(host.substring(host.lastIndexOf('-') + 1));
        }
        if (id < 0 || id >= p.count()) {
            throw new IllegalStateException("Identifiant de philosophe invalide : " + id);
        }
        return new Identity(id, p.count(), p.peerUrl(id));
    }
}
